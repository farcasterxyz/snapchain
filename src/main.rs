use informalsystems_malachitebft_metrics::{Metrics, SharedRegistry};
use snapchain::connectors::fname::FnameRequest;
use snapchain::connectors::onchain_events::{ChainClients, OnchainEventsRequest};
use snapchain::consensus::consensus::SystemMessage;
use snapchain::core::types::SnapchainValidatorContext;
use snapchain::mempool::block_receiver::BlockReceiver;
use snapchain::mempool::l1_gate::GossipL1Gate;
use snapchain::mempool::l1_validator::L1Validator;
use snapchain::mempool::mempool::{Mempool, MempoolRequest, RateLimits, ReadNodeMempool};
use snapchain::mempool::routing;
use snapchain::network::admin_server::MyAdminService;
use snapchain::network::api_listener::{ApiListener, TrackRequests};
use snapchain::network::gossip::{GossipEvent, SnapchainGossip};
use snapchain::network::http_server::HubHttpServiceImpl;
use snapchain::network::replication::{self, ReplicationServer, Replicator};
use snapchain::network::server::MyHubService;
use snapchain::node::snapchain_node::SnapchainNode;
use snapchain::node::snapchain_read_node::SnapchainReadNode;
use snapchain::proto::admin_service_server::AdminServiceServer;
use snapchain::proto::hub_service_server::HubServiceServer;
use snapchain::proto::replication_service_server::ReplicationServiceServer;
use snapchain::storage::db::snapshot::{download_snapshots, BootstrapMethod};
use snapchain::storage::db::RocksDB;
use snapchain::storage::store::block_engine::BlockStores;
use snapchain::storage::store::engine::{PostCommitMessage, Senders};
use snapchain::storage::store::node_local_state::{self, LocalStateStore};
use snapchain::storage::store::stores::Stores;
use snapchain::utils::statsd_wrapper::StatsdClientWrapper;
use std::collections::{HashMap, HashSet};
use std::error::Error;
use std::future::Future;
use std::net::SocketAddr;
use std::process;
use std::sync::Arc;
use std::{fs, net};
use tokio::net::TcpListener;
use tokio::select;
use tokio::signal::ctrl_c;
use tokio::sync::{broadcast, mpsc, watch};
use tokio_cron_scheduler::JobScheduler;
use tonic::transport::Server;
use tracing::{debug, error, info, warn};
use tracing_subscriber::EnvFilter;

const VERSION: Option<&str> = option_env!("CARGO_PKG_VERSION");

/// Detects gRPC clients that vanished with a request in flight, such as an
/// abandoned `Subscribe` stream. Idle connections are closed by the API listener.
const GRPC_KEEPALIVE_INTERVAL: std::time::Duration = std::time::Duration::from_secs(60);
const GRPC_KEEPALIVE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(20);

async fn start_servers(
    app_config: &snapchain::cfg::Config,
    local_peer_id_str: String,
    gossip_tx: mpsc::Sender<GossipEvent<SnapchainValidatorContext>>,
    mempool_tx: mpsc::Sender<MempoolRequest>,
    shutdown_tx: mpsc::Sender<()>,
    onchain_events_request_tx: broadcast::Sender<OnchainEventsRequest>,
    fname_request_tx: broadcast::Sender<FnameRequest>,
    statsd_client: StatsdClientWrapper,
    shard_stores: HashMap<u32, Stores>,
    shard_senders: HashMap<u32, Senders>,
    block_stores: BlockStores,
    l1_validator: Arc<L1Validator>,
    replicator: Option<Arc<replication::replicator::Replicator>>,
    local_state_store: LocalStateStore,
    rate_limits: Option<Arc<RateLimits>>,
) {
    let grpc_addr = app_config.rpc_address.clone();
    let grpc_socket_addr: SocketAddr = grpc_addr.parse().unwrap();

    let admin_service = MyAdminService::new(
        app_config.admin_rpc_auth.clone(),
        mempool_tx.clone(),
        onchain_events_request_tx,
        fname_request_tx,
        shard_stores.clone(),
        block_stores.clone(),
        app_config.snapshot.clone(),
        app_config.fc_network,
        statsd_client.clone(),
        local_state_store,
    );

    let fname_lookup: Option<Arc<dyn snapchain::connectors::fname::FnameTransferLookup>> =
        if app_config.fnames.disable {
            None
        } else {
            Some(Arc::new(
                snapchain::connectors::fname::HttpFnameTransferLookup::new(
                    app_config.fnames.url.clone(),
                ),
            ))
        };

    // Validator public keys (hex) used to classify peers in the mesh view by
    // deriving each validator's PeerId — the latest set per shard, unioned
    // (same source as the diagnostics gate, so the two stay consistent).
    let validator_hex_keys: Vec<String> = app_config.consensus.latest_validator_public_keys();

    let service = Arc::new(
        MyHubService::new(
            app_config.rpc_auth.clone(),
            app_config.admin_rpc_auth.clone(),
            validator_hex_keys,
            block_stores.clone(),
            shard_stores.clone(),
            shard_senders,
            statsd_client.clone(),
            app_config.consensus.num_shards,
            app_config.fc_network,
            Box::new(routing::ShardRouter {}),
            mempool_tx.clone(),
            gossip_tx,
            l1_validator,
            VERSION.unwrap_or("unknown").to_string(),
            local_peer_id_str,
            fname_lookup,
            app_config.mesh.clone(),
        )
        .with_rate_limits(rate_limits),
    );

    let replication_service = if let Some(replicator) = replicator {
        let service = ReplicationServiceServer::new(ReplicationServer::new(
            replicator,
            block_stores.clone(),
            statsd_client.clone(),
        ));
        Some(service)
    } else {
        None
    };

    // Every node raises its fd limit, not only replicators: the API connection caps
    // below are sized from it.
    let fd_limit = Replicator::ensure_ulimit();
    let mut api_connections = app_config.api_connections.clone();
    api_connections.max_connections = api_connections.effective_max_connections(fd_limit);
    info!(
        fd_limit,
        max_connections = api_connections.max_connections,
        max_connections_per_ip = api_connections.max_connections_per_ip,
        idle_timeout_secs = api_connections.idle_timeout_secs,
        "API connection limits (per listener)"
    );

    let grpc_service = service.clone();
    let grpc_shutdown_tx = shutdown_tx.clone();
    let grpc_connections = api_connections.clone();
    let grpc_statsd = statsd_client.clone();

    tokio::spawn(async move {
        let listener = match TcpListener::bind(grpc_socket_addr).await {
            Ok(listener) => listener,
            Err(e) => {
                error!(grpc_addr = grpc_addr, error = ?e, "Failed to bind gRPC listener");
                grpc_shutdown_tx.send(()).await.ok();
                return;
            }
        };
        let listener = ApiListener::new(listener, &grpc_connections, "grpc", Some(grpc_statsd));
        info!(grpc_addr = grpc_addr, "GrpcService listening",);
        let body_timeout = grpc_connections.request_body_timeout();
        let mut server = Server::builder()
            .http2_keepalive_interval(Some(GRPC_KEEPALIVE_INTERVAL))
            .http2_keepalive_timeout(Some(GRPC_KEEPALIVE_TIMEOUT))
            .add_service(TrackRequests::new(
                HubServiceServer::from_arc(grpc_service),
                body_timeout,
            ));

        if admin_service.enabled() {
            let admin_service = AdminServiceServer::new(admin_service);
            server = server.add_service(TrackRequests::new(admin_service, body_timeout));
        }

        if let Some(replication_service) = replication_service {
            server = server.add_service(TrackRequests::new(replication_service, body_timeout));
        }

        let resp = server.serve_with_incoming(listener.into_incoming()).await;

        let msg = "grpc server stopped";
        match resp {
            Ok(()) => error!(msg),
            Err(e) => error!(error = ?e, "{}", msg),
        }

        grpc_shutdown_tx.send(()).await.ok();
    });

    let http_addr = app_config.http_address.clone();
    let http_socket_addr: SocketAddr = http_addr.parse().unwrap();

    let http_shutdown_tx = shutdown_tx.clone();
    let http_server_config = app_config.http_server.clone();
    let http_service = HubHttpServiceImpl {
        service: service.clone(),
    };
    // Built once and shared across all connections — maps peers to human-readable
    // names for the mesh JSON / UI.
    let mesh_nodes = Arc::new(snapchain::network::mesh::nodes::NodeRegistry::from_config(
        &app_config.mesh,
    ));
    info!(
        known_nodes = mesh_nodes.len(),
        "Mesh known-node registry loaded"
    );
    let http_statsd = statsd_client.clone();
    tokio::spawn(async move {
        let listener = TcpListener::bind(http_socket_addr).await.unwrap();
        let listener = ApiListener::new(listener, &api_connections, "http", Some(http_statsd));
        info!(http_addr = http_addr, "HttpService listening",);
        let accept_handle = snapchain::network::http_server::spawn_http_server(
            listener,
            http_service,
            http_server_config,
            mesh_nodes,
        );
        // Match the previous behaviour: when the accept loop exits, signal shutdown.
        let _ = accept_handle.await;
        http_shutdown_tx.send(()).await.ok();
    });
}

async fn schedule_background_jobs(
    app_config: &snapchain::cfg::Config,
    shard_stores: HashMap<u32, Stores>,
    block_stores: BlockStores,
    sync_complete_rx: watch::Receiver<bool>,
    statsd_client: StatsdClientWrapper,
) {
    let sched = JobScheduler::new().await.unwrap();
    let mut jobs = vec![];
    if app_config.read_node {
        if let Some(block_retention) = app_config.pruning.block_retention {
            let schedule = "0 0 10 * * *"; // 10am UTC every day
            let job = snapchain::jobs::block_pruning::block_pruning_job(
                schedule,
                block_retention,
                block_stores.clone(),
                shard_stores.clone(),
                sync_complete_rx,
            )
            .unwrap();
            jobs.push(job);
        }
    }

    let event_pruning_schedule = app_config
        .pruning
        .event_pruning_schedule
        .as_deref()
        .unwrap_or("0 0 0 * * *"); // default: midnight UTC every day
    let event_pruning_job = snapchain::jobs::event_pruning::event_pruning_job(
        event_pruning_schedule,
        app_config.pruning.event_retention,
        shard_stores.clone(),
    )
    .unwrap_or_else(|e| {
        panic!(
            "invalid pruning.event_pruning_schedule {:?} (expected 6-field cron 'sec min hour day month dow'): {:?}",
            event_pruning_schedule, e
        )
    });
    jobs.push(event_pruning_job);

    if app_config.snapshot.snapshot_upload_enabled() {
        let snapshot_upload_job = snapchain::jobs::snapshot_upload::snapshot_upload_job(
            "0 0 5 * * *", // 5 AM UTC every day
            app_config.snapshot.clone(),
            app_config.fc_network,
            block_stores.clone(),
            shard_stores.clone(),
            statsd_client,
        )
        .unwrap();
        jobs.push(snapshot_upload_job);
    }

    for job in jobs {
        sched.add(job).await.unwrap();
    }

    sched.start().await.unwrap();
}

fn is_dir_empty(path: &str) -> std::io::Result<bool> {
    let mut entries = fs::read_dir(path)?;
    Ok(entries.next().is_none())
}

/// Spawns a task the node cannot run without. If it ever returns or panics, the node exits
/// with an error so its supervisor restarts it, rather than running on without it.
fn spawn_critical<F>(name: &'static str, task: F, system_tx: mpsc::Sender<SystemMessage>)
where
    F: Future<Output = ()> + Send + 'static,
{
    let handle = tokio::spawn(task);
    tokio::spawn(async move {
        let reason = match handle.await {
            Ok(()) => format!("{} task exited", name),
            Err(err) => format!("{} task failed: {}", name, err),
        };
        if let Err(err) = system_tx.send(SystemMessage::ExitWithError(reason)).await {
            error!("Could not request exit after {} task ended: {}", name, err);
            process::exit(1);
        }
    });
}

fn create_replicator(
    app_config: &snapchain::cfg::Config,
    shard_stores: HashMap<u32, Stores>,
    statsd_client: StatsdClientWrapper,
) -> Result<Arc<replication::Replicator>, Box<dyn Error>> {
    let soft_limit = Replicator::ensure_ulimit();
    if soft_limit < Replicator::ULIMIT_MIN {
        error!("The current file descriptor limit ({}) is too low to start the replicator. Replicator will be disabled", soft_limit);
        return Err(format!("File descriptor limit too low: {}", soft_limit).into());
    }

    if soft_limit < Replicator::ULIMIT_RECOMMENDED {
        warn!("The current file descriptor limit ({}) is too low. Please set it to at > {} to ensure stable operation of the replicator", soft_limit, Replicator::ULIMIT_RECOMMENDED);
    }

    info!(
        "Starting replicator with file descriptor limit: {}",
        soft_limit
    );

    let replication_stores = Arc::new(replication::ReplicationStores::new(
        shard_stores,
        statsd_client.clone(),
        app_config.fc_network.clone(),
    ));
    let replicator = replication::Replicator::new_with_options(
        replication_stores,
        statsd_client,
        replication::ReplicatorSnapshotOptions {
            interval: app_config.replication.snapshot_interval,
            max_age: app_config.replication.snapshot_max_age,
        },
    );

    Ok(Arc::new(replicator))
}

/// Peers allowed to publish on the validator-only gossip topics: the validators of each
/// shard's set at its height in `heights`, and of every later set.
fn consensus_publishers(
    config: &snapchain::consensus::consensus::Config,
    heights: &HashMap<u32, u64>,
) -> HashSet<libp2p::PeerId> {
    snapchain::network::mesh::view::build_validator_peer_ids(
        config
            .current_and_upcoming_validator_public_keys(heights)
            .iter(),
    )
    .into_keys()
    .collect()
}

/// Narrows the validator-only gossip topics to the validator sets that are current or
/// upcoming at this node's chain heights. A shard whose height can't be read keeps all
/// of its sets.
async fn narrow_consensus_publishers(
    config: &snapchain::consensus::consensus::Config,
    block_stores: &BlockStores,
    shard_stores: &HashMap<u32, Stores>,
    gossip_tx: &mpsc::Sender<GossipEvent<SnapchainValidatorContext>>,
) {
    let mut heights = HashMap::new();
    match block_stores.block_store.max_block_number() {
        Ok(height) => {
            heights.insert(0, height);
        }
        Err(e) => warn!(error = ?e, "Couldn't read the block shard height"),
    }
    for (shard_id, stores) in shard_stores {
        match stores.shard_store.max_block_number() {
            Ok(height) => {
                heights.insert(*shard_id, height);
            }
            Err(e) => warn!(shard_id, error = ?e, "Couldn't read the shard height"),
        }
    }
    info!(
        ?heights,
        "Limiting validator-only gossip topics to the current and upcoming validator sets"
    );
    let publishers = consensus_publishers(config, &heights);
    if gossip_tx
        .send(GossipEvent::SetConsensusPublishers(publishers))
        .await
        .is_err()
    {
        warn!("Gossip stopped before the validator-only topic publishers were narrowed");
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    // Initialize rustls before any HTTPS or gRPC.
    rustls::crypto::CryptoProvider::install_default(rustls::crypto::ring::default_provider())
        .expect("Failed to install rustls crypto provider");

    let args: Vec<String> = std::env::args().collect();

    let app_config = match snapchain::cfg::load_and_merge_config(args) {
        Ok(config) => config,
        Err(e) => {
            eprintln!("Error: {}", e);
            process::exit(1);
        }
    };

    let env_filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    match app_config.log_format.as_str() {
        "text" => tracing_subscriber::fmt().with_env_filter(env_filter).init(),
        "json" => tracing_subscriber::fmt()
            .json()
            .with_env_filter(env_filter)
            .init(),
        _ => {
            return Err(format!("Invalid log format: {}", app_config.log_format).into());
        }
    }

    if app_config.statsd.prefix == "" {
        // TODO: consider removing this check
        return Err("statsd prefix must be specified in config".into());
    }

    let (statsd_host, statsd_port) = match app_config.statsd.addr.split_once(':') {
        Some((host, port)) => {
            if host.is_empty() || port.is_empty() {
                return Err("statsd address must be in the format host:port".into());
            }
            Ok((host.to_string(), port.parse::<u16>()?))
        }
        None => Err(format!(
            "invalid statsd address: {}",
            app_config.statsd.addr
        )),
    }?;

    // Deploy scripts run `snapchain --check-config` between rewriting config.toml
    // (fc config pull) and restarting the node, so a bad config fails here — before
    // the running node is stopped — rather than as a crash loop after. Placed after
    // the log_format and statsd checks so everything main() itself validates
    // pure-config (no side effects) is covered; --clear-db stays behind the gate,
    // since a validation run must never touch the database. Note the gate is
    // otherwise loader-deep only — values that panic later in startup (e.g. a
    // malformed consensus.private_key) are not exercised here.
    if app_config.check_config {
        println!("config OK");
        return Ok(());
    }

    if app_config.clear_db {
        let db_dir = format!("{}", app_config.rocksdb_dir);
        if std::path::Path::new(&db_dir).exists() {
            let remove_result = std::fs::remove_dir_all(db_dir.clone());
            if let Err(e) = remove_result {
                error!("Failed to clear db at {:?}: {}", db_dir, e);
            }
            let create_result = std::fs::create_dir_all(db_dir.clone());
            if let Err(e) = create_result {
                error!("Failed to create db dir at {:?}: {}", db_dir, e);
            }
            warn!("Cleared db at {:?}", db_dir);
        } else {
            warn!("No db to clear at {:?}", db_dir);
        }
    }

    let host = (statsd_host, statsd_port);
    let socket = net::UdpSocket::bind("0.0.0.0:0").unwrap();
    let sink = cadence::UdpMetricSink::from(host, socket)?;
    let statsd_client =
        cadence::StatsdClient::builder(app_config.statsd.prefix.as_str(), sink).build();
    let statsd_client = StatsdClientWrapper::new(statsd_client, app_config.statsd.use_tags);

    // We only use snapshots if the db directory doesn't exist or is empty.
    // If the user sets [force_load_db_from_snapshot], load the snapshot without checking directory contents.
    let db_is_empty = !fs::exists(app_config.rocksdb_dir.clone()).unwrap()
        || is_dir_empty(&app_config.rocksdb_dir).unwrap();

    if db_is_empty {
        match app_config.snapshot.bootstrap_method {
            BootstrapMethod::Replicate => {
                use snapchain::bootstrap::replication::service::{
                    ReplicatorBootstrap, WorkUnitResponse,
                };
                use tokio::time::{sleep, Duration};

                info!("Starting node with replication bootstrap");
                let replicator = ReplicatorBootstrap::new(statsd_client.clone(), &app_config);

                match replicator.bootstrap_using_replication().await {
                    Ok(r) => {
                        // Check for the specific success response
                        if r == WorkUnitResponse::Finished {
                            info!("Bootstrap using replication was successful. Will start snapchain now...");
                            // Sleep for 5 seconds to allow any pending logs to be flushed and the gossip to shutdown and free the port
                            sleep(Duration::from_secs(5)).await;
                        } else {
                            error!(
                                "Replication bootstrap stopped with status: {:?}. Exiting.",
                                r
                            );
                            process::exit(1);
                        }
                    }
                    Err(e) => {
                        error!("Replication bootstrap failed:\n{}\nPlease check your network connection and restart to resume.", e);
                        process::exit(1);
                    }
                }
            }
            BootstrapMethod::Snapshot => {
                if app_config.snapshot.force_load_db_from_snapshot
                    || app_config.snapshot.load_db_from_snapshot
                {
                    info!("Downloading snapshots (legacy method)");
                    let mut shard_ids = app_config.consensus.shard_ids.clone();
                    shard_ids.push(0);
                    // Raise if the download fails. If there's a persistent issue, disable snapshot download.
                    download_snapshots(
                        app_config.fc_network,
                        &app_config.snapshot,
                        app_config.rocksdb_dir.clone(),
                        shard_ids,
                    )
                    .await
                    .unwrap();
                }
            }
        }
    } else if app_config.snapshot.force_load_db_from_snapshot {
        // Force snapshot load even if DB exists
        info!("Force downloading snapshots");
        let mut shard_ids = app_config.consensus.shard_ids.clone();
        shard_ids.push(0);
        download_snapshots(
            app_config.fc_network,
            &app_config.snapshot,
            app_config.rocksdb_dir.clone(),
            shard_ids,
        )
        .await
        .unwrap();
    };

    let keypair = app_config.consensus.keypair().clone();

    let (system_tx, mut system_rx) = mpsc::channel::<SystemMessage>(16384);
    let (mempool_tx, mempool_rx) = mpsc::channel(app_config.mempool.queue_size as usize);

    let gossip_result = SnapchainGossip::create(
        keypair.clone(),
        &app_config.gossip,
        Some(system_tx.clone()),
        app_config.read_node,
        app_config.fc_network,
        statsd_client.clone(),
    )
    .await;

    if let Err(e) = gossip_result {
        error!(error = ?e, "Failed to create SnapchainGossip");
        return Ok(());
    }

    let mut gossip = gossip_result?;
    // Validator PeerIds permitted to query the mesh-diagnostics behaviour;
    // the gossip responder answers only these peers (fail-closed otherwise).
    let validator_peers: HashSet<_> = snapchain::network::mesh::view::build_validator_peer_ids(
        app_config.consensus.latest_validator_public_keys().iter(),
    )
    .into_keys()
    .collect();
    gossip.set_validator_peers(validator_peers);
    // Only validators publish on the consensus and decided-values topics. Chain heights
    // aren't known until the stores open, so every configured set counts until then.
    gossip.set_consensus_publishers(consensus_publishers(&app_config.consensus, &HashMap::new()));
    let local_peer_id = gossip.swarm.local_peer_id().clone();
    let read_or_validator = if app_config.read_node {
        "read"
    } else {
        "validator"
    };
    info!(
        "Starting Snapchain {} node with public key: {} ({})",
        read_or_validator,
        hex::encode(keypair.public().to_bytes()),
        local_peer_id.to_string()
    );

    let gossip_tx = gossip.tx.clone();
    let local_peer_id_str = local_peer_id.to_string();
    // Grab a handle to the per-peer gossip metrics before the gossip value is
    // moved into the spawned task, so we can register the counters into the
    // shared Prometheus registry below.
    let gossip_metrics = gossip.metrics();

    // Spawn the libp2p Swarm event loop now, ahead of SnapchainNode::create().
    // Driving it in parallel with shard DB init lets QUIC keep-alives and
    // gossipsub control messages flow during the heavy boot window, instead
    // of being deferred until after all RocksDB stores are open.
    spawn_critical(
        "Gossip",
        async move {
            info!("Starting gossip");
            gossip.start().await;
        },
        system_tx.clone(),
    );

    let (shutdown_tx, mut shutdown_rx) = mpsc::channel::<()>(1);

    let registry = SharedRegistry::global();
    // Use the new non-global metrics registry when we upgrade to newer version of malachite
    let _ = Metrics::register(registry);
    // Register per-peer gossip counters alongside the consensus metrics.
    gossip_metrics.register(registry);
    let (messages_request_tx, messages_request_rx) = mpsc::channel(100);

    let chains_clients = ChainClients::new(&app_config);

    let (sync_complete_tx, sync_complete_rx) = watch::channel(false);

    let (onchain_events_request_tx, onchain_events_request_rx) = broadcast::channel(100);
    let (fname_request_tx, fname_request_rx) = broadcast::channel(100);

    let shared_block_cache = rocksdb::Cache::new_lru_cache(512 * 1024 * 1024);
    let global_db = RocksDB::open_global_db_with_cache(
        &app_config.rocksdb_dir,
        Some(shared_block_cache.clone()),
    );
    let local_state_store = LocalStateStore::new(global_db);

    if app_config.read_node {
        // Setup post-commit channel if replication is enabled
        let (engine_post_commit_tx, engine_post_commit_rx) = if app_config.replication.enable {
            // TODO: consider increasing the buffer size to prevent blocking across multiple shards
            let (tx, rx) = mpsc::channel::<PostCommitMessage>(1);
            (Some(tx), Some(rx))
        } else {
            (None, None)
        };

        let node = SnapchainReadNode::create(
            keypair.clone(),
            app_config.consensus.clone(),
            local_peer_id,
            gossip_tx.clone(),
            system_tx.clone(),
            app_config.rocksdb_dir.clone(),
            statsd_client.clone(),
            app_config.fc_network,
            registry,
            engine_post_commit_tx,
            Some(shared_block_cache.clone()),
        )
        .await;
        narrow_consensus_publishers(
            &app_config.consensus,
            &node.block_stores,
            &node.shard_stores,
            &gossip_tx,
        )
        .await;

        schedule_background_jobs(
            &app_config,
            node.shard_stores.clone(),
            node.block_stores.clone(),
            sync_complete_rx,
            statsd_client.clone(),
        )
        .await;

        let mut mempool = ReadNodeMempool::new(
            mempool_rx,
            app_config.consensus.num_shards,
            node.shard_stores.clone(),
            node.block_stores.clone(),
            gossip_tx.clone(),
            statsd_client.clone(),
            app_config.fc_network,
        );
        spawn_critical(
            "Mempool",
            async move { mempool.run().await },
            system_tx.clone(),
        );

        // Setup replication if enabled
        let replicator: Option<Arc<replication::Replicator>> = if app_config.replication.enable {
            let replicator = create_replicator(
                &app_config,
                node.shard_stores.clone(),
                statsd_client.clone(),
            );

            match replicator {
                Ok(replicator) => {
                    let spawned_replicator = replicator.clone();
                    tokio::spawn(async move {
                        replication::replicator::run(
                            spawned_replicator,
                            engine_post_commit_rx.unwrap(),
                        )
                        .await;
                    });
                    Some(replicator)
                }
                Err(e) => {
                    error!("Could not create replicator: {}", e);
                    None
                }
            }
        } else {
            None
        };

        let l1_validator = Arc::new(L1Validator::new(
            chains_clients,
            node.shard_stores.clone(),
            Box::new(routing::ShardRouter {}),
            app_config.consensus.num_shards,
            app_config.fc_network,
            app_config.l1_gate.cache_config(),
        ));

        let gossip_mempool_tx = mempool_tx.clone();
        start_servers(
            &app_config,
            local_peer_id_str.clone(),
            gossip_tx.clone(),
            mempool_tx,
            shutdown_tx,
            onchain_events_request_tx,
            fname_request_tx,
            statsd_client,
            node.shard_stores.clone(),
            node.shard_senders.clone(),
            node.block_stores.clone(),
            l1_validator,
            replicator,
            local_state_store.clone(),
            None,
        )
        .await;

        let mut shards_finished_syncing = HashSet::new();
        loop {
            select! {
                _ = ctrl_c() => {
                    info!("Received Ctrl-C, shutting down");
                    node.stop();
                    return Ok(());
                }
                _ = shutdown_rx.recv() => {
                    error!("Received shutdown signal, shutting down");
                    node.stop();
                    return Ok(());
                }
                Some(msg) = system_rx.recv() => {
                    match msg {
                        SystemMessage::ReadNodeFinishedInitialSync {shard_id} => {
                            info!({shard_id}, "Initial sync completed for shard");
                            shards_finished_syncing.insert(shard_id);
                            // [num_shards] doesn't account for the block shard, so account for it manually
                            if shards_finished_syncing.len() as u32 == app_config.consensus.num_shards + 1 {
                                info!("Initial sync completed for all shards");

                                if let Err(err) = sync_complete_tx.send(true)
                                {
                                    // This happens if there's no block retention threshold configured
                                    info!("Could not send sync complete message to jobs: {}", err.to_string());
                                }

                                if let Err(err) =
                                gossip_tx.send(GossipEvent::SubscribeToDecidedValuesTopic()).await {
                                    panic!("Could not send sync complete message to gossip: {}", err.to_string());
                                }
                            }
                        }
                        SystemMessage::BlockRequest {block_event_seqnum: _ , block_tx: _ } => {},
                        SystemMessage::MalachiteNetwork(shard, event) => {
                            // Forward to appropriate consensus actors
                            node.dispatch_network_event(shard, event);
                        },
                        // Read nodes keep no mempool, but check gossiped messages so gossip only
                        // relays the ones that pass.
                        SystemMessage::Mempool(request) => {
                            if let Err(e) = gossip_mempool_tx.try_send(request) {
                                debug!("Failed to check gossiped mempool message: {:?}", e);
                            }
                        },
                        SystemMessage::DecidedValueForReadNode(decided_value) => {
                            node.dispatch_decided_value(decided_value);
                        }
                        SystemMessage::ExitWithError(err) => {
                            error!("Exiting due to: {}", err);
                            node.stop();
                            return Err(err.into());
                        }
                    }
                }
            }
        }
    } else {
        let (shard_decision_tx, shard_decision_rx) = broadcast::channel(100);

        let (block_tx, block_rx) = broadcast::channel(1000);

        // Setup post-commit channel if replication is enabled
        let (engine_post_commit_tx, engine_post_commit_rx) = if app_config.replication.enable {
            // TODO: consider increasing the buffer size to prevent blocking across multiple shards
            let (tx, rx) = mpsc::channel::<PostCommitMessage>(1);
            (Some(tx), Some(rx))
        } else {
            (None, None)
        };

        let node = SnapchainNode::create(
            keypair.clone(),
            app_config.consensus.clone(),
            local_peer_id,
            gossip_tx.clone(),
            shard_decision_tx,
            Some(block_tx.clone()),
            messages_request_tx,
            local_state_store.clone(),
            app_config.rocksdb_dir.clone(),
            statsd_client.clone(),
            app_config.fc_network,
            registry,
            engine_post_commit_tx,
            Some(shared_block_cache.clone()),
        )
        .await;
        narrow_consensus_publishers(
            &app_config.consensus,
            &node.block_stores,
            &node.shard_stores,
            &gossip_tx,
        )
        .await;

        schedule_background_jobs(
            &app_config,
            node.shard_stores.clone(),
            node.block_stores.clone(),
            sync_complete_rx,
            statsd_client.clone(),
        )
        .await;

        let mut mempool = Mempool::new(
            app_config.mempool.clone(),
            app_config.fc_network,
            mempool_rx,
            messages_request_rx,
            app_config.consensus.num_shards,
            node.shard_stores.clone(),
            node.block_stores.clone(),
            gossip_tx.clone(),
            shard_decision_rx,
            block_rx,
            statsd_client.clone(),
        );
        let rpc_rate_limits = mempool.rate_limits_for_rpc();
        spawn_critical(
            "Mempool",
            async move { mempool.run().await },
            system_tx.clone(),
        );

        if !app_config.fnames.disable {
            let mut fetcher = snapchain::connectors::fname::Fetcher::new(
                app_config.fnames.clone(),
                mempool_tx.clone(),
                statsd_client.clone(),
                local_state_store.clone(),
                fname_request_rx,
            );

            tokio::spawn(async move {
                fetcher.run().await;
            });
        }

        if !app_config.onchain_events.rpc_url.is_empty() {
            let mut onchain_events_subscriber =
                snapchain::connectors::onchain_events::Subscriber::new(
                    &app_config.onchain_events,
                    node_local_state::Chain::Optimism,
                    app_config.fc_network,
                    mempool_tx.clone(),
                    statsd_client.clone(),
                    local_state_store.clone(),
                    onchain_events_request_rx,
                )?;
            tokio::spawn(async move {
                let result = onchain_events_subscriber.run().await;
                match result {
                    Ok(()) => {}
                    Err(e) => {
                        error!("Error subscribing to on chain events on optimism {:#?}", e);
                    }
                }
            });
        }

        if !app_config.base_onchain_events.rpc_url.is_empty() {
            let mut onchain_events_subscriber =
                snapchain::connectors::onchain_events::Subscriber::new(
                    &app_config.base_onchain_events,
                    node_local_state::Chain::Base,
                    app_config.fc_network,
                    mempool_tx.clone(),
                    statsd_client.clone(),
                    local_state_store.clone(),
                    onchain_events_request_tx.subscribe(),
                )?;
            tokio::spawn(async move {
                let result = onchain_events_subscriber.run().await;
                match result {
                    Ok(()) => {}
                    Err(e) => {
                        error!("Error subscribing to on chain events on base {:#?}", e);
                    }
                }
            });
        }

        // Setup replication if enabled
        let replicator: Option<Arc<replication::Replicator>> = if app_config.replication.enable {
            let replicator = create_replicator(
                &app_config,
                node.shard_stores.clone(),
                statsd_client.clone(),
            );

            match replicator {
                Ok(replicator) => {
                    let spawned_replicator = replicator.clone();
                    tokio::spawn(async move {
                        replication::replicator::run(
                            spawned_replicator,
                            engine_post_commit_rx.unwrap(),
                        )
                        .await;
                    });
                    Some(replicator)
                }
                Err(e) => {
                    error!("Could not create replicator: {}", e);
                    None
                }
            }
        } else {
            None
        };

        if app_config.block_receiver.enabled {
            for shard_id in app_config.consensus.shard_ids.iter() {
                let senders = node.shard_senders.get(shard_id).unwrap();
                let mut block_receiver = BlockReceiver {
                    shard_id: *shard_id,
                    stores: node.shard_stores.get(shard_id).unwrap().clone(),
                    block_rx: block_tx.subscribe(),
                    mempool_tx: mempool_tx.clone(),
                    system_tx: system_tx.clone(),
                    event_rx: senders.events_tx.subscribe(),
                    validator_sets: app_config.consensus.to_stored_validator_sets(0), // We care about the validator sets for shard 0 blocks only
                    config: app_config.block_receiver.clone(),
                    statsd: statsd_client.clone(),
                };
                tokio::spawn(async move { block_receiver.run().await });
            }
        }

        let l1_validator = Arc::new(L1Validator::new(
            chains_clients,
            node.shard_stores.clone(),
            Box::new(routing::ShardRouter {}),
            app_config.consensus.num_shards,
            app_config.fc_network,
            app_config.l1_gate.cache_config(),
        ));
        let (gossip_l1_gate, gossip_l1_gate_worker) = GossipL1Gate::new(
            app_config.l1_gate.clone(),
            l1_validator.clone(),
            app_config.fc_network,
            mempool_tx.clone(),
            statsd_client.clone(),
        );
        tokio::spawn(gossip_l1_gate_worker.run());

        start_servers(
            &app_config,
            local_peer_id_str.clone(),
            gossip_tx.clone(),
            mempool_tx.clone(),
            shutdown_tx.clone(),
            onchain_events_request_tx,
            fname_request_tx,
            statsd_client,
            node.shard_stores.clone(),
            node.shard_senders.clone(),
            node.block_stores.clone(),
            l1_validator,
            replicator,
            local_state_store.clone(),
            rpc_rate_limits,
        )
        .await;

        // TODO(aditi): We may want to reconsider this code when we upload snapshots on a schedule.
        if app_config.snapshot.backup_on_startup {
            let shard_ids = app_config.consensus.shard_ids.clone();
            let block_stores = node.block_stores.clone();
            let mut dbs = HashMap::new();
            dbs.insert(0, block_stores.db.clone());
            node.shard_stores
                .iter()
                .for_each(|(shard_id, shard_store)| {
                    dbs.insert(*shard_id, shard_store.shard_store.db.clone());
                });
            tokio::spawn(async move {
                info!(
                    "Backing up {:?} shard databases to {:?}",
                    shard_ids, app_config.snapshot.backup_dir
                );
                let timestamp = chrono::Utc::now().timestamp_millis();
                dbs.iter().for_each(|(shard_id, db)| {
                    snapchain::storage::db::backup::backup_db(
                        db.clone(),
                        &app_config.snapshot.backup_dir,
                        *shard_id,
                        timestamp,
                    )
                    .unwrap();
                });
            });
        }

        // Wait for the readiness signal before entering the consensus loop.
        // Today the signal fires synchronously at the end of
        // SnapchainNode::create(), so this returns immediately. The gate is in
        // place so a future change that introduces real concurrency in node
        // init (e.g., parallel shard DB open via spawn_blocking) can hold
        // consensus message dispatch until the actors are ready, without
        // changing the call site here.
        {
            let mut wal_replay_complete = node.wal_replay_complete.clone();
            if !*wal_replay_complete.borrow() {
                info!("Waiting for WAL replay to complete before consensus participation");
                let _ = wal_replay_complete.changed().await;
            }
            info!("Validator initialization complete; entering consensus loop");
        }

        // Kick it off
        loop {
            select! {
                _ = ctrl_c() => {
                    info!("Received Ctrl-C, shutting down");
                    node.stop();
                    return Ok(());
                }
                _ = shutdown_rx.recv() => {
                    error!("Received shutdown signal, shutting down");
                    node.stop();
                    return Ok(());
                }
                Some(msg) = system_rx.recv() => {
                    match msg {
                        SystemMessage::MalachiteNetwork(shard, event) => {
                            // Forward to appropriate consensus actors
                            node.dispatch(shard, event);
                        },
                        SystemMessage::Mempool(msg) => gossip_l1_gate.admit(msg),
                        SystemMessage::BlockRequest {block_event_seqnum, block_tx } => {
                            let block= node.block_stores.get_block_by_event_seqnum(block_event_seqnum);
                            block_tx.send(block).unwrap();
                        },
                        SystemMessage::DecidedValueForReadNode(_) => {
                            // Ignore these for validator nodes
                        }
                        SystemMessage::ReadNodeFinishedInitialSync{shard_id: _} => {
                            // Ignore these for validator nodes
                            sync_complete_tx.send(true)?; // TODO: is this necessary?
                        },
                        SystemMessage::ExitWithError(err) => {
                            error!("Exiting due to: {}", err);
                            node.stop();
                            return Err(err.into());
                        }
                    }
                }
            }
        }
    }
}
