use ed25519_dalek::SigningKey;
use hex;
use informalsystems_malachitebft_metrics::SharedRegistry;
use libp2p::identity::ed25519::Keypair;
use libp2p::PeerId;
use parking_lot::Mutex;
use snapchain::connectors::onchain_events::{Chain, ChainAPI, ChainClients, EnsError};
use snapchain::consensus::consensus::{SystemMessage, ValidatorSetConfig};
use snapchain::consensus::proposer::GENESIS_MESSAGE;
use snapchain::core::types::SnapchainValidatorContext;
use snapchain::core::util::FarcasterTime;
use snapchain::core::validations::error::ValidationError;
use snapchain::core::validations::verification::VerificationAddressClaim;
use snapchain::mempool::block_receiver::{self, BlockReceiver};
use snapchain::mempool::l1_gate::{self, GossipL1Gate};
use snapchain::mempool::l1_validator::L1Validator;
use snapchain::mempool::mempool::{
    self, Mempool, MempoolMessagesRequest, MempoolRequest, MempoolSource, ReadNodeMempool,
};
use snapchain::mempool::routing::{self, MessageRouter, ShardRouter};
use snapchain::network::gossip::{GossipEvent, SnapchainGossip};
use snapchain::network::server::MyHubService;
use snapchain::node::snapchain_node::SnapchainNode;
use snapchain::node::snapchain_read_node::SnapchainReadNode;
use snapchain::proto::hub_service_client::HubServiceClient;
use snapchain::proto::hub_service_server::HubServiceServer;
use snapchain::proto::{self, CastId, Height, HubEventType, SubscribeRequest, UserDataRequest};
use snapchain::proto::{
    Block, FarcasterNetwork, IdRegisterEventType, MessageType, SignerEventType,
};
use snapchain::storage::db::{PageOptions, RocksDB, RocksDbTransactionBatch};
use snapchain::storage::store::account::{
    get_gasless_key_record, CastStore, OnchainEventStore, UserDataStore, VerificationStore,
};
use snapchain::storage::store::block_engine::BlockStores;
use snapchain::storage::store::mempool_poller::MempoolMessage;
use snapchain::storage::store::node_local_state::LocalStateStore;
use snapchain::storage::store::stores::Stores;
use snapchain::storage::trie::merkle_trie::{self, TrieKey};
use snapchain::utils::factory::{self, messages_factory};
use snapchain::utils::statsd_wrapper::StatsdClientWrapper;
use snapchain::version::version::{EngineVersion, VersionSchedule};
use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::sync::{Arc, LazyLock};
use tokio::sync::{broadcast, mpsc, Semaphore, SemaphorePermit};
use tokio::time;
use tonic::transport::{Channel, Server};
use tonic::Request;
use tracing::{error, info};
// use tracing_subscriber::EnvFilter;

const HOST_FOR_TEST: &str = "127.0.0.1";
const BASE_PORT_FOR_TEST: u32 = 9482;

// Tracks ports already handed out by `get_available_port` within this test
// process. Without it, two validators in the same test can rand-pick the
// same port between this helper's drop-then-bind probe and the caller's
// own bind, racing on AddrInUse.
static CLAIMED_PORTS: LazyLock<Mutex<HashSet<u32>>> = LazyLock::new(|| Mutex::new(HashSet::new()));

fn get_available_port() -> u32 {
    // Probe BOTH TCP and UDP because gossip binds UDP/QUIC while gRPC binds
    // TCP, and a port can be free on one protocol while in-use on the other.
    // Cap attempts so the helper fails loudly if the claimed-set ever fills
    // the range, instead of spinning forever.
    const MAX_ATTEMPTS: usize = 1000;
    const PORT_RANGE: u32 = 10_000;
    // `CLAIMED_PORTS` does not reach across processes, so each side draws from its own range.
    let base_port = BASE_PORT_FOR_TEST + if in_own_process() { PORT_RANGE } else { 0 };
    for _ in 0..MAX_ATTEMPTS {
        let port = base_port + (rand::random::<u32>() % PORT_RANGE);
        if !CLAIMED_PORTS.lock().insert(port) {
            continue;
        }
        let addr = format!("{}:{}", HOST_FOR_TEST, port);
        // Scope the probe sockets so they drop before we either return or release
        // the claim — otherwise on a partial-bind failure another caller can take
        // the port while our half-bound probe is still holding the address.
        let bound_both = {
            let tcp = std::net::TcpListener::bind(&addr);
            let udp = std::net::UdpSocket::bind(&addr);
            tcp.is_ok() && udp.is_ok()
        };
        if bound_both {
            return port;
        }
        CLAIMED_PORTS.lock().remove(&port);
    }
    panic!(
        "get_available_port: exhausted {MAX_ATTEMPTS} attempts; {} ports claimed in this process",
        CLAIMED_PORTS.lock().len(),
    );
}

const DEFAULT_TEST_SLOTS: usize = 4;

/// Limits how many tests in this file run a network at once. Set `CONSENSUS_TEST_SLOTS` to change
/// the limit.
static TEST_SLOTS: LazyLock<Semaphore> = LazyLock::new(|| {
    let slots = match std::env::var("CONSENSUS_TEST_SLOTS") {
        Ok(value) => value
            .parse()
            .ok()
            .filter(|slots| *slots > 0)
            .unwrap_or_else(|| {
                panic!("CONSENSUS_TEST_SLOTS: expected a positive integer, got {value:?}")
            }),
        Err(_) => DEFAULT_TEST_SLOTS,
    };
    Semaphore::new(slots)
});

/// Waits for a free slot. Bind the permit before creating a network, so that it is released only
/// after the network has shut down.
async fn test_slot() -> SemaphorePermit<'static> {
    TEST_SLOTS.acquire().await.unwrap()
}

const OWN_PROCESS_ENV: &str = "CONSENSUS_TEST_OWN_PROCESS";

fn in_own_process() -> bool {
    std::env::var_os(OWN_PROCESS_ENV).is_some()
}

/// Runs `test_name` again in a process of its own, for a test that changes process-wide state
/// other networks would see. Returns `false` in that process, where the caller runs the test
/// body, and `true` in the original one once the test has passed.
async fn ran_in_own_process(test_name: &str) -> bool {
    if in_own_process() {
        return false;
    }
    let output = tokio::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", test_name, "--nocapture"])
        .env(OWN_PROCESS_ENV, "1")
        .kill_on_drop(true)
        .output()
        .await
        .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    print!("{stdout}{}", String::from_utf8_lossy(&output.stderr));
    // A name that matches no test also exits successfully.
    assert!(
        output.status.success() && stdout.contains("1 passed"),
        "{test_name} failed in its own process: {}",
        output.status
    );
    true
}

fn make_tmp_path() -> String {
    tempfile::tempdir()
        .unwrap()
        .path()
        .as_os_str()
        .to_string_lossy()
        .to_string()
}

async fn wait_for<F, T>(f: F, timeout: time::Duration, tick: time::Duration) -> Option<T>
where
    F: Fn() -> Option<T>,
{
    let start = tokio::time::Instant::now();

    loop {
        if let Some(result) = f() {
            return Some(result);
        }

        if start.elapsed() > timeout {
            return None;
        }

        tokio::time::sleep(tick).await;
    }
}

/// Stand-in for the L1/Base RPCs a validator consults for ENS ownership and
/// ERC-1271 contract signatures. Tests seed it with the on-chain state that
/// genuine messages rely on; anything not seeded fails the check, as an
/// unresolvable name or a rejected `isValidSignature` would on a real chain.
#[derive(Default)]
struct MockChainState {
    ens_names: Mutex<HashMap<String, Vec<u8>>>,
    /// `(contract address, claim signature)` pairs the contract accepts.
    contract_signatures: Mutex<HashSet<(Vec<u8>, Vec<u8>)>>,
}

impl MockChainState {
    fn set_ens_owner(&self, name: &str, owner: Vec<u8>) {
        self.ens_names.lock().insert(name.to_string(), owner);
    }

    fn accept_contract_signature(&self, address: Vec<u8>, claim_signature: Vec<u8>) {
        self.contract_signatures
            .lock()
            .insert((address, claim_signature));
    }

    fn chain_clients(self: &Arc<Self>) -> ChainClients {
        let mut chain_api_map: HashMap<Chain, Box<dyn ChainAPI>> = HashMap::new();
        for chain in [Chain::EthMainnet, Chain::BaseMainnet] {
            chain_api_map.insert(chain, Box::new(MockChainClient(self.clone())));
        }
        ChainClients { chain_api_map }
    }
}

struct MockChainClient(Arc<MockChainState>);

#[async_trait::async_trait]
impl ChainAPI for MockChainClient {
    async fn resolve_ens_name(&self, name: String) -> Result<alloy_primitives::Address, EnsError> {
        match self.0.ens_names.lock().get(&name) {
            Some(owner) => Ok(alloy_primitives::Address::from_slice(owner)),
            None => Err(EnsError::ResolverNotFound(name)),
        }
    }

    async fn verify_contract_signature(
        &self,
        _claim: VerificationAddressClaim,
        body: &proto::VerificationAddAddressBody,
    ) -> Result<(), ValidationError> {
        let key = (body.address.clone(), body.claim_signature.clone());
        if self.0.contract_signatures.lock().contains(&key) {
            Ok(())
        } else {
            Err(ValidationError::InvalidSignature)
        }
    }
}

trait Node {
    fn block_stores(&self) -> &BlockStores;
    fn shard_stores(&self) -> &HashMap<u32, Stores>;

    fn num_blocks(&self) -> usize {
        let blocks_page = self
            .block_stores()
            .block_store
            .get_blocks(0, None, &PageOptions::default())
            .unwrap();
        blocks_page.blocks.len()
    }

    fn num_shard_chunks(&self, shard_id: u32) -> usize {
        let stores = self.shard_stores().get(&shard_id).unwrap();
        stores.shard_store.get_shard_chunks(0, None).unwrap().len()
    }

    fn total_messages(&self) -> usize {
        let mut messages_count = 0;
        for (_shard_id, stores) in self.shard_stores().iter() {
            for chunk in stores.shard_store.get_shard_chunks(0, None).unwrap() {
                for tx in chunk.transactions.iter() {
                    messages_count += tx.user_messages.len();
                }
            }
        }
        messages_count
    }

    fn num_block_events(&self) -> u64 {
        self.block_stores().block_event_store.max_seqnum().unwrap()
    }

    fn fid_registered(&self, fid: u64) -> Option<proto::OnChainEvent> {
        for stores in self.shard_stores().values() {
            if let Ok(result) = OnchainEventStore::get_id_register_event_by_fid(
                &stores.onchain_event_store,
                fid,
                None,
            ) {
                if result.is_some() {
                    return Some(result.unwrap());
                }
            }
        }

        return None;
    }

    fn cast_added(&self, fid: u64, hash: Vec<u8>) -> Option<proto::Message> {
        for stores in self.shard_stores().values() {
            if let Ok(result) = CastStore::get_cast_add(&stores.cast_store, fid, hash.clone()) {
                if result.is_some() {
                    return result;
                }
            }
        }
        None
    }

    fn user_data(&self, fid: u64, user_data_type: proto::UserDataType) -> Option<proto::Message> {
        self.shard_stores().values().find_map(|stores| {
            UserDataStore::get_user_data_by_fid_and_type(
                &stores.user_data_store,
                fid,
                user_data_type,
            )
            .ok()
        })
    }

    fn get_username_proof(&self, fname: String) -> Option<proto::UserNameProof> {
        for stores in self.shard_stores().values() {
            let proof = UserDataStore::get_username_proof(
                &stores.user_data_store,
                &mut RocksDbTransactionBatch::new(),
                &fname.as_bytes().to_vec(),
            )
            .unwrap();

            if proof.is_some() {
                return proof;
            }
        }
        None
    }
}

struct NodeForTest {
    node: SnapchainNode,
    db: Arc<RocksDB>,
    mempool_tx: mpsc::Sender<MempoolRequest>,
    handles: Vec<tokio::task::JoinHandle<()>>,
    grpc_port: u32,
    global_data_dir: String,
    shards_data_dir: String,
    keep_db_on_drop: bool,
    peer_id: PeerId,
    peer_blocklist: Arc<Mutex<HashSet<PeerId>>>,
    /// Shared `MyHubService` so the HTTP smoke test can boot an HTTP server
    /// against the same underlying stores + mempool wiring as the gRPC server.
    hub_service: Arc<MyHubService>,
    /// Set to true once the boot one-shot unsub/sub cycle fires for the
    /// first direct-peer `ConnectionEstablished` on this validator. Tests
    /// poll this when `direct_peers` is configured to assert the cycle ran.
    boot_resub_done: std::sync::Arc<std::sync::atomic::AtomicBool>,
    /// Lifetime count of `direct_peer_force_bounce` events. Tests poll this
    /// to assert the periodic self-heal sweep disconnected an unhealthy
    /// direct peer.
    direct_peer_force_bounce_count: std::sync::Arc<std::sync::atomic::AtomicU64>,
    /// Lifetime count of gossiped messages this validator's L1 gate rejected
    /// on their L1 check. Tests poll this to assert a forged message reached
    /// the gate and was refused, rather than inferring it from absence.
    l1_rejection_count: std::sync::Arc<std::sync::atomic::AtomicU64>,
}

impl Node for NodeForTest {
    fn block_stores(&self) -> &BlockStores {
        &self.node.block_stores
    }
    fn shard_stores(&self) -> &HashMap<u32, Stores> {
        &self.node.shard_stores
    }
}

impl Drop for NodeForTest {
    fn drop(&mut self) {
        self.node.stop();
        for handle in self.handles.iter() {
            handle.abort();
        }
        if !self.keep_db_on_drop {
            self.db.destroy().unwrap();
            for (_, stores) in self.node.shard_stores.iter_mut() {
                stores.shard_store.db.destroy().unwrap();
            }
        }
    }
}

struct ReadNodeForTest {
    handles: Vec<tokio::task::JoinHandle<()>>,
    node: SnapchainReadNode,
    db: Arc<RocksDB>,
    mempool_tx: mpsc::Sender<MempoolRequest>,
    _messages_request_rx: mpsc::Receiver<MempoolMessagesRequest>,
    gossip_tx: mpsc::Sender<GossipEvent<SnapchainValidatorContext>>,
    gossip_address: String,
    /// `ExitWithError` messages the node raised. Production exits on the first one.
    exit_errors: Arc<Mutex<Vec<String>>>,
    /// Hashes of every block and shard chunk that arrived as decided-value gossip, so a test
    /// can confirm that values it published reached the node.
    decided_value_hashes: Arc<Mutex<HashSet<Vec<u8>>>>,
}

impl Node for ReadNodeForTest {
    fn block_stores(&self) -> &BlockStores {
        &self.node.block_stores
    }
    fn shard_stores(&self) -> &HashMap<u32, Stores> {
        &self.node.shard_stores
    }
}

impl Drop for ReadNodeForTest {
    fn drop(&mut self) {
        self.node.stop();
        for handle in self.handles.iter() {
            handle.abort();
        }
        self.db.destroy().unwrap();
        for (_, stores) in self.node.shard_stores.iter_mut() {
            stores.shard_store.db.destroy().unwrap();
        }
    }
}

impl ReadNodeForTest {
    pub async fn create(
        keypair: Keypair,
        num_shards: u32,
        validator_sets: &Vec<ValidatorSetConfig>,
        gossip_address: String,
        bootstrap_address: String,
    ) -> Self {
        let statsd_client = StatsdClientWrapper::new(
            cadence::StatsdClient::builder("", cadence::NopMetricSink {}).build(),
            true,
        );

        let config =
            snapchain::network::gossip::Config::new(gossip_address.clone(), bootstrap_address);

        let mut consensus_config = snapchain::consensus::consensus::Config::default();
        consensus_config =
            consensus_config.with((1..=num_shards).collect(), validator_sets.clone());

        let (system_tx, mut system_rx) = mpsc::channel::<SystemMessage>(100);
        let exit_errors = Arc::new(Mutex::new(Vec::new()));
        let decided_value_hashes = Arc::new(Mutex::new(HashSet::new()));

        let fc_network = FarcasterNetwork::Devnet;
        // `read_node=true` so this gossip handle subscribes to the same topics
        // a real read node would (notably MEMPOOL_TOPIC, post-#865) and joins
        // the corresponding meshes — without that, end-to-end tests of the
        // submit-to-read-node path can't exercise the mempool gossip leg.
        let mut gossip = SnapchainGossip::create(
            keypair.clone(),
            &config,
            Some(system_tx.clone()),
            true,
            fc_network,
            statsd_client.clone(),
        )
        .await
        .unwrap();
        let gossip_tx = gossip.tx.clone();

        let registry = SharedRegistry::global();
        let peer_id = gossip.swarm.local_peer_id().clone();
        println!("StartNode read node peer id: {}", peer_id.to_string());
        let data_dir = &make_tmp_path();
        let db = Arc::new(RocksDB::new(data_dir));
        db.open().unwrap();
        let (_, messages_request_rx) = mpsc::channel(100);
        let node = SnapchainReadNode::create(
            keypair.clone(),
            consensus_config,
            peer_id,
            gossip_tx.clone(),
            system_tx.clone(),
            make_tmp_path(),
            statsd_client.clone(),
            fc_network,
            registry,
            None,
            None,
        )
        .await;

        let mut join_handles = Vec::new();

        let handle = tokio::spawn(async move {
            gossip.start().await;
        });
        join_handles.push(handle);

        // Wire up a ReadNodeMempool so RPC-submitted messages hit the same
        // ingress path the production read node uses: validate against local
        // shard stores, then re-broadcast over gossip for validators to pick
        // up. The `mempool_tx` is exposed via `submit_message_via_mempool`.
        let (mempool_tx, mempool_rx) = mpsc::channel(100);
        let mut mempool = ReadNodeMempool::new(
            mempool_rx,
            num_shards,
            node.shard_stores.clone(),
            node.block_stores.clone(),
            gossip_tx.clone(),
            statsd_client.clone(),
            fc_network,
        );
        let handle = tokio::spawn(async move { mempool.run().await });
        join_handles.push(handle);

        let node_for_dispatch = node.clone();
        let mempool_tx_for_router = mempool_tx.clone();
        let exit_errors_for_dispatch = exit_errors.clone();
        let decided_value_hashes_for_dispatch = decided_value_hashes.clone();
        let handle = tokio::spawn(async move {
            loop {
                if let Some(system_event) = system_rx.recv().await {
                    match system_event {
                        SystemMessage::MalachiteNetwork(event_shard, event) => {
                            node_for_dispatch.dispatch_network_event(event_shard, event);
                        }
                        SystemMessage::Mempool(req) => {
                            // Inbound mempool gossip on this read node — forward
                            // to the local ReadNodeMempool. It will short-circuit
                            // re-broadcasting because the source is `Gossip`.
                            let _ = mempool_tx_for_router.send(req).await;
                        }
                        SystemMessage::DecidedValueForReadNode(decided_value) => {
                            let hash = match &decided_value.value {
                                Some(proto::decided_value::Value::Block(block)) => {
                                    Some(block.hash.clone())
                                }
                                Some(proto::decided_value::Value::Shard(chunk)) => {
                                    Some(chunk.hash.clone())
                                }
                                None => None,
                            };
                            if let Some(hash) = hash {
                                decided_value_hashes_for_dispatch.lock().insert(hash);
                            }
                            // Mirror main.rs.
                            node_for_dispatch.dispatch_decided_value(decided_value);
                        }
                        SystemMessage::ExitWithError(err) => {
                            exit_errors_for_dispatch.lock().push(err);
                        }
                        _ => {
                            // noop
                        }
                    }
                }
            }
        });
        join_handles.push(handle);

        Self {
            handles: join_handles,
            node,
            db: db.clone(),
            mempool_tx,
            _messages_request_rx: messages_request_rx,
            gossip_tx,
            gossip_address,
            exit_errors,
            decided_value_hashes,
        }
    }

    /// Joins the decided-values topic, which a production read node does once its initial sync
    /// completes. Validators publish each value they propose there.
    pub async fn subscribe_to_decided_values(&self) {
        self.gossip_tx
            .send(GossipEvent::SubscribeToDecidedValuesTopic())
            .await
            .expect("read node gossip channel closed");
    }

    pub fn exit_errors(&self) -> Vec<String> {
        self.exit_errors.lock().clone()
    }

    pub fn received_decided_value(&self, hash: &[u8]) -> bool {
        self.decided_value_hashes.lock().contains(hash)
    }

    /// Submits `message` to this read node's mempool with `MempoolSource::RPC`,
    /// matching what `MyHubService::submit_message` does for client gRPC calls.
    /// On success the read node validates against its local shard stores and
    /// re-broadcasts via gossip for validators to pick up.
    pub async fn submit_message_via_mempool(
        &self,
        message: proto::Message,
    ) -> Result<(), snapchain::core::error::HubError> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        self.mempool_tx
            .send(MempoolRequest::AddMessage(
                MempoolMessage::UserMessage(message),
                MempoolSource::RPC,
                Some(tx),
            ))
            .await
            .expect("read node mempool channel closed");
        rx.await.expect("read node mempool dropped reply channel")
    }
}

impl NodeForTest {
    /// Boots a single validator with the given keypair, shard count, gossip and gRPC
    /// addresses, and validator set. `keep_db_on_drop=false` is the default (DBs are
    /// destroyed when the node is dropped); set to `true` for warm-restart tests.
    /// `direct_peers` injects a comma-separated list of PeerIds into the gossip config
    /// so the validator opts into the direct_peers-driven mesh self-heal code paths.
    /// `direct_peers` is the comma-separated PeerId list to inject into the gossip
    /// config — tests for the post-restart mesh self-heal use this to opt the validator
    /// into the direct_peers-driven boot one-shot and periodic sweep code paths.
    pub async fn create_with_options(
        keypair: Keypair,
        num_shards: u32,
        grpc_port: u32,
        validator_sets: &Vec<ValidatorSetConfig>,
        gossip_address: String,
        bootstrap_address: String,
        global_data_dir: Option<String>,
        shards_data_dir: Option<String>,
        keep_db_on_drop: bool,
        direct_peers: Option<String>,
        chain_state: Arc<MockChainState>,
    ) -> Self {
        let statsd_client = StatsdClientWrapper::new(
            cadence::StatsdClient::builder("", cadence::NopMetricSink {}).build(),
            true,
        );
        let mut config =
            snapchain::network::gossip::Config::new(gossip_address.clone(), bootstrap_address)
                .with_announce_address(gossip_address);
        if let Some(direct) = direct_peers {
            config = config.with_direct_peers(direct);
        }

        let mut consensus_config = snapchain::consensus::consensus::Config::default();
        consensus_config =
            consensus_config.with((1..=num_shards).collect(), validator_sets.clone());
        consensus_config.block_time = time::Duration::from_millis(250);
        // TODO(aditi): We need to figure out the right values for these timeouts. 1s (default) is long, but these are too short.
        // consensus_config.propose_time = time::Duration::from_millis(250);
        // consensus_config.prevote_time = time::Duration::from_millis(100);
        // consensus_config.precommit_time = time::Duration::from_millis(100);
        // consensus_config.step_delta = time::Duration::from_millis(100);
        consensus_config.sync_status_update_interval = time::Duration::from_millis(250); // This is aggressive but makes sync faster in the tests

        let (system_tx, mut system_rx) = mpsc::channel::<SystemMessage>(100);
        let fc_network = FarcasterNetwork::Devnet;

        let mut gossip = SnapchainGossip::create(
            keypair.clone(),
            &config,
            Some(system_tx.clone()),
            false,
            fc_network,
            statsd_client.clone(),
        )
        .await
        .unwrap();
        let gossip_tx = gossip.tx.clone();

        let registry = SharedRegistry::global();
        let peer_id = gossip.swarm.local_peer_id().clone();
        // Captured before `gossip` is moved into the spawn task below — tests
        // reach in to install partition-blocklist entries from this handle.
        let peer_blocklist = gossip.peer_blocklist_handle();
        let boot_resub_done = gossip.boot_resub_done_handle();
        let direct_peer_force_bounce_count = gossip.direct_peer_force_bounce_count_handle();
        println!("StartNode validator peer id: {}", peer_id.to_string());
        let (block_tx, mut block_rx) = broadcast::channel::<Block>(100);
        let global_data_dir = global_data_dir.unwrap_or_else(make_tmp_path);
        let shards_data_dir = shards_data_dir.unwrap_or_else(make_tmp_path);
        let db = Arc::new(RocksDB::new(&global_data_dir));
        db.open().unwrap();
        let global_db = RocksDB::open_global_db(&global_data_dir);
        let node_local_store = LocalStateStore::new(global_db);
        let (messages_request_tx, messages_request_rx) = mpsc::channel(100);
        let (shard_decision_tx, shard_decision_rx) = broadcast::channel(100);
        let node = SnapchainNode::create(
            keypair.clone(),
            consensus_config.clone(),
            peer_id,
            gossip_tx.clone(),
            shard_decision_tx,
            Some(block_tx.clone()),
            messages_request_tx,
            node_local_store,
            shards_data_dir.clone(),
            statsd_client.clone(),
            fc_network,
            registry,
            None,
            None,
        )
        .await;

        let node_id = node.id();
        let assert_valid_block = move |block: &Block| {
            let header = block.header.as_ref().unwrap();
            let chunks_count = block
                .shard_witness
                .as_ref()
                .unwrap()
                .shard_chunk_witnesses
                .len();
            info!(
                hash = hex::encode(&block.hash),
                height = header.height.as_ref().map(|h| h.block_number),
                id = node_id,
                chunks = chunks_count,
                "decided block",
            );

            if block.header.as_ref().unwrap().height.unwrap() == Height::new(0, 1) {
                assert_eq!(
                    block.header.as_ref().unwrap().parent_hash,
                    GENESIS_MESSAGE.as_bytes().to_vec()
                )
            }

            assert_eq!(chunks_count, num_shards as usize);
        };

        let mut join_handles = Vec::new();

        let handle = tokio::spawn(async move {
            while let Ok(block) = block_rx.recv().await {
                assert_valid_block(&block);
            }
        });
        join_handles.push(handle);

        let grpc_addr = format!("0.0.0.0:{}", grpc_port);
        let addr = grpc_addr.clone();
        let (mempool_tx, mempool_rx) = mpsc::channel(100);
        let mut mempool = Mempool::new(
            mempool::Config::default(),
            fc_network,
            mempool_rx,
            messages_request_rx,
            num_shards,
            node.shard_stores.clone(),
            node.block_stores.clone(),
            gossip_tx.clone(),
            shard_decision_rx,
            block_tx.subscribe(),
            statsd_client.clone(),
        );
        let rpc_rate_limits = mempool.rate_limits_for_rpc();
        let handle = tokio::spawn(async move { mempool.run().await });
        join_handles.push(handle);

        let l1_validator = Arc::new(L1Validator::new(
            chain_state.chain_clients(),
            node.shard_stores.clone(),
            Box::new(routing::ShardRouter {}),
            num_shards,
            fc_network,
            l1_gate::Config::default().cache_config(),
        ));
        let (gossip_l1_gate, gossip_l1_gate_worker) = GossipL1Gate::new(
            l1_gate::Config::default(),
            l1_validator.clone(),
            fc_network,
            mempool_tx.clone(),
            statsd_client.clone(),
        );
        join_handles.push(tokio::spawn(gossip_l1_gate_worker.run()));
        let l1_rejection_count = gossip_l1_gate.l1_rejection_count_handle();

        let hub_service = Arc::new(
            MyHubService::new(
                "".to_string(),
                "".to_string(),
                vec![],
                node.block_stores.clone(),
                node.shard_stores.clone(),
                node.shard_senders.clone(),
                statsd_client.clone(),
                num_shards,
                FarcasterNetwork::Devnet,
                // Match the router used inside `Mempool` (`ShardRouter`). Using a different
                // router here would route gRPC `submit_message` simulations to a different
                // shard than the one mempool/consensus committed the on-chain registrations
                // to, causing "unknown fid" failures despite the FID being registered.
                Box::new(routing::ShardRouter {}),
                mempool_tx.clone(),
                gossip_tx.clone(),
                l1_validator,
                "".to_string(),
                "".to_string(),
                None,
                Default::default(),
            )
            .with_rate_limits(rpc_rate_limits),
        );

        let grpc_service = hub_service.clone();
        let handle = tokio::spawn(async move {
            let grpc_socket_addr: SocketAddr = addr.parse().unwrap();
            let resp = Server::builder()
                .add_service(HubServiceServer::from_arc(grpc_service))
                .serve(grpc_socket_addr)
                .await;

            let msg = "grpc server stopped";
            match resp {
                Ok(()) => error!(msg),
                Err(e) => error!(error = ?e, "{}", msg),
            }
        });
        join_handles.push(handle);

        let handle = tokio::spawn(async move {
            gossip.start().await;
        });
        join_handles.push(handle);

        for shard_id in 1..num_shards + 1 {
            let senders = node.shard_senders.get(&shard_id).unwrap();
            let mut block_receiver = BlockReceiver {
                shard_id: shard_id,
                stores: node.shard_stores.get(&shard_id).unwrap().clone(),
                block_rx: block_tx.subscribe(),
                mempool_tx: mempool_tx.clone(),
                system_tx: system_tx.clone(),
                event_rx: senders.events_tx.subscribe(),
                validator_sets: consensus_config.to_stored_validator_sets(shard_id),
                config: block_receiver::Config {
                    enabled: true,
                    ..block_receiver::Config::default()
                },
                statsd: statsd_client.clone(),
            };
            let handle = tokio::spawn(async move { block_receiver.run().await });
            join_handles.push(handle);
        }

        let node_for_dispatch = node.clone();
        let handle = tokio::spawn(async move {
            loop {
                if let Some(system_event) = system_rx.recv().await {
                    match system_event {
                        SystemMessage::MalachiteNetwork(event_shard, event) => {
                            node_for_dispatch.dispatch(event_shard, event);
                        }
                        SystemMessage::Mempool(req) => {
                            // Mirror main.rs: gossip-received mempool messages
                            // pass the L1 gate into the local mempool. Without
                            // this, mempool-gossip propagation between
                            // validators is not actually exercised by the test
                            // harness — the cast still propagates via
                            // consensus, masking bugs in the gossip ingress path.
                            gossip_l1_gate.admit(req);
                        }
                        SystemMessage::BlockRequest {
                            block_event_seqnum,
                            block_tx,
                        } => {
                            let block = node_for_dispatch
                                .block_stores
                                .get_block_by_event_seqnum(block_event_seqnum);
                            block_tx.send(block).unwrap();
                        }
                        _ => {
                            // noop
                        }
                    }
                }
            }
        });
        join_handles.push(handle);

        Self {
            node,
            db: db.clone(),
            mempool_tx,
            handles: join_handles,
            grpc_port,
            global_data_dir,
            shards_data_dir,
            keep_db_on_drop,
            peer_id,
            peer_blocklist,
            hub_service,
            boot_resub_done,
            direct_peer_force_bounce_count,
            l1_rejection_count,
        }
    }

    /// Test-side accessor: was the boot one-shot unsub/sub cycle exercised on
    /// this validator yet? Returns `false` for validators not configured with
    /// `direct_peers` (the cycle gates on first direct-peer connect).
    pub fn boot_resub_done(&self) -> bool {
        self.boot_resub_done
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Test-side accessor: lifetime count of self-heal-driven peer
    /// disconnects. Mirrors the `gossip.direct_peer_force_bounce` statsd
    /// counter.
    pub fn direct_peer_force_bounce_count(&self) -> u64 {
        self.direct_peer_force_bounce_count
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Test-side accessor: lifetime count of gossiped messages rejected by
    /// their L1 check. Mirrors the `l1_gate.rejected{reason=l1_check_failed}`
    /// statsd counter.
    pub fn l1_rejection_count(&self) -> u64 {
        self.l1_rejection_count
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Returns a shared handle to this validator's `MyHubService`. Used by the
    /// HTTP smoke test to boot an HTTP server on top of the same stores and
    /// mempool wiring that the gRPC server is using.
    pub fn hub_service(&self) -> Arc<MyHubService> {
        self.hub_service.clone()
    }

    pub async fn add_message(
        &self,
        message: MempoolMessage,
        source: MempoolSource,
        rx: Option<tokio::sync::oneshot::Sender<Result<(), snapchain::core::error::HubError>>>,
    ) -> Result<(), mpsc::error::SendError<MempoolRequest>> {
        self.mempool_tx
            .send(MempoolRequest::AddMessage(message, source, rx))
            .await
    }

    /// Dial this validator's gRPC listener and return a fresh client.
    /// The server binds 0.0.0.0:{grpc_port}; clients dial 127.0.0.1.
    pub async fn client(&self) -> HubServiceClient<Channel> {
        let addr = format!("http://127.0.0.1:{}", self.grpc_port);
        // Retry briefly because the server may still be starting up on the first call after creation.
        let deadline = tokio::time::Instant::now() + tokio::time::Duration::from_secs(5);
        loop {
            match HubServiceClient::connect(addr.clone()).await {
                Ok(client) => return client,
                Err(e) => {
                    if tokio::time::Instant::now() >= deadline {
                        panic!("Failed to connect to gRPC at {}: {:?}", addr, e);
                    }
                    tokio::time::sleep(tokio::time::Duration::from_millis(50)).await;
                }
            }
        }
    }

    pub async fn submit_message_via_grpc(
        &self,
        message: proto::Message,
    ) -> Result<proto::Message, tonic::Status> {
        let mut client = self.client().await;
        client
            .submit_message(Request::new(message))
            .await
            .map(|r| r.into_inner())
    }

    pub async fn get_cast_via_grpc(
        &self,
        fid: u64,
        hash: Vec<u8>,
    ) -> Result<proto::Message, tonic::Status> {
        let mut client = self.client().await;
        client
            .get_cast(Request::new(CastId { fid, hash }))
            .await
            .map(|r| r.into_inner())
    }

    pub async fn get_user_data_via_grpc(
        &self,
        fid: u64,
        user_data_type: proto::UserDataType,
    ) -> Result<proto::Message, tonic::Status> {
        let mut client = self.client().await;
        client
            .get_user_data(Request::new(UserDataRequest {
                fid,
                user_data_type: user_data_type as i32,
            }))
            .await
            .map(|r| r.into_inner())
    }

    pub fn peer_id(&self) -> PeerId {
        self.peer_id
    }

    /// Inserts the given peer ids into this validator's gossip blocklist —
    /// any inbound gossip whose immediate sender matches will be dropped.
    /// Used by partition tests; production leaves the set empty.
    pub fn block_peers(&self, peers: &[PeerId]) {
        let mut set = self.peer_blocklist.lock();
        for p in peers {
            set.insert(*p);
        }
    }

    pub fn clear_blocklist(&self) {
        self.peer_blocklist.lock().clear();
    }
}

pub struct TestNetwork {
    num_validator_nodes: u32,
    num_shards: u32,
    keypairs: Vec<Keypair>,
    validator_sets: Vec<ValidatorSetConfig>,
    gossip_addresses: Vec<String>,
    /// Slot per validator. `None` means the validator is currently stopped or paused.
    /// Slots stay index-stable so `restart_validator_node(i)` lands at the same index.
    nodes: Vec<Option<NodeForTest>>,
    read_nodes: Vec<ReadNodeForTest>,
    test_fids: HashMap<u64, (SigningKey, Vec<u8>)>, // FID -> (signer, address)
    /// Per-validator `direct_peers` config (comma-separated PeerId strings).
    /// `None` means no `direct_peers` is configured for that slot — the
    /// existing tests use this to exercise the bootstrap-peer path. Set to
    /// `Some(...)` by `enable_all_to_all_direct_peers` so both `start` and
    /// `restart` carry the same config across the validator's lifetime.
    direct_peers_per_node: Vec<Option<String>>,
    /// L1/Base state shared by every validator's chain clients.
    chain_state: Arc<MockChainState>,
}

/// Derives a libp2p `PeerId` from a snapchain `Keypair` by going through
/// `libp2p::identity::Keypair` — the same conversion `SnapchainGossip::create`
/// does internally. Used by tests to build `direct_peers` strings before any
/// `SnapchainGossip` is constructed.
fn peer_id_from_keypair(kp: &Keypair) -> PeerId {
    let lp: libp2p::identity::Keypair = kp.clone().into();
    PeerId::from(lp.public())
}

impl TestNetwork {
    // These networks can be created in parallel, so make sure the base port is far enough part to avoid conflicts
    pub async fn create(num_validator_nodes: u32, num_shards: u32) -> Self {
        let validator_sets = vec![ValidatorSetConfig {
            effective_at: 0,
            // Filled in after we generate keypairs below.
            validator_public_keys: vec![],
            shard_ids: (1..=num_shards).collect(),
        }];
        Self::create_with_validator_sets(num_validator_nodes, num_shards, validator_sets).await
    }

    /// Creates a TestNetwork with explicit `ValidatorSetConfig` entries. The
    /// `validator_public_keys` of each entry is replaced with the freshly-generated
    /// keypairs so callers don't need to know addresses up-front; if a passed entry
    /// already has a non-empty list, those addresses are kept (used by rotation tests
    /// that want to express "validators [0,1,3] effective at H").
    pub async fn create_with_validator_sets(
        num_validator_nodes: u32,
        num_shards: u32,
        mut validator_sets: Vec<ValidatorSetConfig>,
    ) -> Self {
        let mut keypairs = Vec::new();
        let mut validator_addresses = vec![];
        let mut node_addresses = vec![];
        for _ in 0..num_validator_nodes {
            let keypair = Keypair::generate();
            keypairs.push(keypair.clone());
            validator_addresses.push(hex::encode(keypair.public().to_bytes()));
            let port = get_available_port();
            let gossip_address = format!("/ip4/{HOST_FOR_TEST}/udp/{port}/quic-v1");
            node_addresses.push(gossip_address);
        }

        // For any set whose validator_public_keys is empty, default to "all validators".
        // For sets where the caller passed indices (encoded as the literal string `idx:N`),
        // resolve them against the freshly generated keypairs.
        for set in &mut validator_sets {
            if set.validator_public_keys.is_empty() {
                set.validator_public_keys = validator_addresses.clone();
            } else {
                set.validator_public_keys = set
                    .validator_public_keys
                    .iter()
                    .map(|key| {
                        if let Some(rest) = key.strip_prefix("idx:") {
                            let idx: usize = rest.parse().unwrap_or_else(|_| {
                                panic!(
                                    "validator key {key:?}: expected `idx:<integer>`",
                                )
                            });
                            validator_addresses.get(idx).cloned().unwrap_or_else(|| {
                                panic!(
                                    "validator key {key:?}: idx {idx} out of range (only {} validators were generated)",
                                    validator_addresses.len()
                                )
                            })
                        } else {
                            key.clone()
                        }
                    })
                    .collect();
            }
            if set.shard_ids.is_empty() {
                set.shard_ids = (1..=num_shards).collect();
            }
        }

        Self {
            num_validator_nodes,
            num_shards,
            keypairs,
            validator_sets,
            gossip_addresses: node_addresses,
            nodes: vec![],
            read_nodes: vec![],
            test_fids: HashMap::new(),
            direct_peers_per_node: vec![None; num_validator_nodes as usize],
            chain_state: Arc::new(MockChainState::default()),
        }
    }

    /// Pre-populates `direct_peers_per_node` with a comma-separated list of
    /// every OTHER validator's PeerId, for every slot. After calling this and
    /// then `start_validators`, every validator boots with all peers in its
    /// `direct_peers` config — exercising the boot one-shot and periodic
    /// self-heal sweep code paths in `gossip.rs`. Restarts preserve the
    /// config so the cycle re-fires after each restart.
    pub fn enable_all_to_all_direct_peers(&mut self) {
        let peer_ids: Vec<PeerId> = self.keypairs.iter().map(peer_id_from_keypair).collect();
        for i in 0..self.num_validator_nodes as usize {
            let direct: String = peer_ids
                .iter()
                .enumerate()
                .filter_map(|(j, p)| (j != i).then(|| p.to_string()))
                .collect::<Vec<_>>()
                .join(",");
            self.direct_peers_per_node[i] = Some(direct);
        }
    }

    /// Iterates validators that are currently running (i.e. not stopped/paused).
    fn live_nodes(&self) -> impl Iterator<Item = &NodeForTest> {
        self.nodes.iter().filter_map(|n| n.as_ref())
    }

    /// First running validator — convenience for "any healthy node" reads/submissions.
    fn first_live_node(&self) -> &NodeForTest {
        self.live_nodes()
            .next()
            .expect("no live validators in the network")
    }

    /// Bootstrap address list using only live validators' gossip addresses, used when
    /// (re)starting a node so it dials peers that are actually accepting connections.
    fn live_bootstrap_addresses(&self) -> String {
        let live_indices: std::collections::HashSet<usize> = self
            .nodes
            .iter()
            .enumerate()
            .filter_map(|(i, n)| n.as_ref().map(|_| i))
            .collect();
        self.gossip_addresses
            .iter()
            .enumerate()
            .filter_map(|(i, addr)| live_indices.contains(&i).then(|| addr.clone()))
            .collect::<Vec<_>>()
            .join(",")
    }

    async fn start_validator_node(&mut self, index: u32) {
        let keypair = self.keypairs[index as usize].clone();
        let gossip_address = self.gossip_addresses[index as usize].clone();
        let grpc_port = get_available_port();
        let direct_peers = self.direct_peers_per_node[index as usize].clone();
        let node = NodeForTest::create_with_options(
            keypair,
            self.num_shards,
            grpc_port,
            &self.validator_sets,
            gossip_address,
            self.gossip_addresses.join(","),
            None,
            None,
            false,
            direct_peers,
            self.chain_state.clone(),
        )
        .await;
        // Pad the slot vector if needed and place the node at its assigned index.
        while self.nodes.len() <= index as usize {
            self.nodes.push(None);
        }
        self.nodes[index as usize] = Some(node);
    }

    /// Stops the validator at `index` without preserving its on-disk state. The
    /// surviving validators must keep producing blocks if their voting power exceeds
    /// the BFT threshold. Use `restart_validator_node` to bring it back from a fresh
    /// DB (catching up via consensus sync) or `resume_validator_node` to bring it
    /// back against the original DB (after a `pause_validator_node`).
    pub async fn stop_validator_node(&mut self, index: usize) {
        let slot_count = self.nodes.len();
        let slot = self.nodes.get_mut(index).unwrap_or_else(|| {
            panic!(
                "stop_validator_node({index}): index out of range (have {slot_count} validator slots)"
            )
        });
        let node = slot
            .take()
            .unwrap_or_else(|| panic!("stop_validator_node({index}): slot is already vacant"));
        // Drop runs cleanup synchronously: stops the node, aborts handles, destroys DBs
        // (because `keep_db_on_drop` was false for the default code path).
        drop(node);
        // Give the OS a moment to release the gossip + gRPC ports.
        tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;
    }

    /// Brings a stopped validator back online with a fresh tempdir DB. The
    /// keypair (and therefore validator-set identity) is preserved, so the node
    /// rejoins the existing validator set and catches up via consensus sync.
    pub async fn restart_validator_node(&mut self, index: usize) {
        assert!(
            self.nodes.get(index).map(|s| s.is_none()).unwrap_or(true),
            "restart_validator_node called on a slot that is still occupied"
        );
        let keypair = self.keypairs[index].clone();
        // Allocate a fresh gossip address — re-binding the original port
        // immediately after a stop is racy, especially with QUIC.
        let port = get_available_port();
        let new_gossip_address = format!("/ip4/{HOST_FOR_TEST}/udp/{port}/quic-v1");
        self.gossip_addresses[index] = new_gossip_address.clone();
        let grpc_port = get_available_port();
        let bootstrap = self.live_bootstrap_addresses();
        let direct_peers = self.direct_peers_per_node[index].clone();
        let node = NodeForTest::create_with_options(
            keypair,
            self.num_shards,
            grpc_port,
            &self.validator_sets,
            new_gossip_address,
            bootstrap,
            None,
            None,
            false,
            direct_peers,
            self.chain_state.clone(),
        )
        .await;
        while self.nodes.len() <= index {
            self.nodes.push(None);
        }
        self.nodes[index] = Some(node);
    }

    /// Pauses a validator while keeping its RocksDBs intact, so a subsequent
    /// `resume_validator_node` boots against the same on-disk state. Tests the
    /// WAL replay / state recovery path that production hits on every deploy.
    pub async fn pause_validator_node(&mut self, index: usize) -> (String, String) {
        let slot = self.nodes.get_mut(index).expect("validator index in range");
        let mut node = slot.take().expect("validator already paused/stopped");
        node.keep_db_on_drop = true;
        let global = node.global_data_dir.clone();
        let shards = node.shards_data_dir.clone();
        drop(node);
        tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;
        (global, shards)
    }

    /// Resumes a paused validator using its preserved on-disk state. Allocates
    /// fresh gossip + gRPC ports because the previous ports may not be reusable
    /// immediately after the bind was released.
    pub async fn resume_validator_node(
        &mut self,
        index: usize,
        global_data_dir: String,
        shards_data_dir: String,
    ) {
        let keypair = self.keypairs[index].clone();
        let port = get_available_port();
        let new_gossip_address = format!("/ip4/{HOST_FOR_TEST}/udp/{port}/quic-v1");
        self.gossip_addresses[index] = new_gossip_address.clone();
        let grpc_port = get_available_port();
        let bootstrap = self.live_bootstrap_addresses();
        let direct_peers = self.direct_peers_per_node[index].clone();
        let node = NodeForTest::create_with_options(
            keypair,
            self.num_shards,
            grpc_port,
            &self.validator_sets,
            new_gossip_address,
            bootstrap,
            Some(global_data_dir),
            Some(shards_data_dir),
            false, // resume's lifetime ends with the test, default cleanup is fine
            direct_peers,
            self.chain_state.clone(),
        )
        .await;
        while self.nodes.len() <= index {
            self.nodes.push(None);
        }
        self.nodes[index] = Some(node);
    }

    /// Installs blocklists on the two given partitions so that gossip flowing
    /// across the partition boundary is dropped on receive. Calling on already
    /// partitioned nodes is additive. `heal_partition` clears every node's set.
    pub fn partition_validators(&self, side_a: &[usize], side_b: &[usize]) {
        let a_peers: Vec<PeerId> = side_a
            .iter()
            .filter_map(|i| {
                self.nodes
                    .get(*i)
                    .and_then(|s| s.as_ref())
                    .map(|n| n.peer_id())
            })
            .collect();
        let b_peers: Vec<PeerId> = side_b
            .iter()
            .filter_map(|i| {
                self.nodes
                    .get(*i)
                    .and_then(|s| s.as_ref())
                    .map(|n| n.peer_id())
            })
            .collect();
        for i in side_a {
            if let Some(node) = self.nodes.get(*i).and_then(|s| s.as_ref()) {
                node.block_peers(&b_peers);
            }
        }
        for i in side_b {
            if let Some(node) = self.nodes.get(*i).and_then(|s| s.as_ref()) {
                node.block_peers(&a_peers);
            }
        }
    }

    pub fn heal_partition(&self) {
        for slot in &self.nodes {
            if let Some(node) = slot.as_ref() {
                node.clear_blocklist();
            }
        }
    }

    /// Like `wait_for_block`, but only requires the validators at the given
    /// indices to reach `height`. Used by crash/partition tests where some
    /// validators are intentionally offline or isolated.
    pub async fn wait_for_block_on_subset(
        &self,
        indices: &[usize],
        height: usize,
        timeout: tokio::time::Duration,
    ) -> Option<()> {
        wait_for(
            || {
                indices
                    .iter()
                    .filter_map(|i| self.nodes.get(*i).and_then(|s| s.as_ref()))
                    .all(|node| node.num_blocks() >= height)
                    .then_some(())
            },
            timeout,
            tokio::time::Duration::from_millis(100),
        )
        .await
    }

    /// Polls the gRPC `GetCast` endpoint of the validators at the given indices
    /// until they all return the message, or the timeout expires. Used by
    /// crash/partition tests so the dead/isolated validators don't fail the wait.
    pub async fn wait_for_cast_on_subset(
        &self,
        indices: &[usize],
        fid: u64,
        hash: Vec<u8>,
        timeout: tokio::time::Duration,
    ) -> Option<proto::Message> {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let mut all_ok = true;
            let mut last_message: Option<proto::Message> = None;
            for i in indices {
                let Some(node) = self.nodes.get(*i).and_then(|s| s.as_ref()) else {
                    all_ok = false;
                    break;
                };
                match node.get_cast_via_grpc(fid, hash.clone()).await {
                    Ok(msg) => last_message = Some(msg),
                    Err(_) => {
                        all_ok = false;
                        break;
                    }
                }
            }
            if all_ok && last_message.is_some() {
                return last_message;
            }
            if tokio::time::Instant::now() >= deadline {
                return None;
            }
            tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;
        }
    }

    /// Returns the latest committed block height observed by validator at `index`.
    pub fn block_height_at(&self, index: usize) -> usize {
        self.nodes
            .get(index)
            .and_then(|s| s.as_ref())
            .map(|n| n.num_blocks())
            .unwrap_or(0)
    }

    async fn start_read_node(&mut self) {
        let keypair = Keypair::generate();
        let port = get_available_port();
        let gossip_address = format!("/ip4/{HOST_FOR_TEST}/udp/{port}/quic-v1");
        let node = ReadNodeForTest::create(
            keypair,
            self.num_shards,
            &self.validator_sets,
            gossip_address,
            self.gossip_addresses.join(","),
        )
        .await;
        self.read_nodes.push(node);
    }

    async fn start_validators(&mut self) {
        for i in 0..self.num_validator_nodes {
            self.start_validator_node(i).await;
        }
    }

    pub fn max_block_event_seqnum(&self) -> u64 {
        self.live_nodes()
            .map(|node| node.num_block_events())
            .max()
            .unwrap_or(0)
    }

    pub fn max_block_height(&self) -> usize {
        self.live_nodes()
            .map(|node| node.num_blocks())
            .max()
            .unwrap_or(0)
    }

    pub fn max_shard_height(&self, shard_id: u32) -> usize {
        self.live_nodes()
            .map(|node| node.num_shard_chunks(shard_id))
            .max()
            .unwrap_or(0)
    }

    pub async fn register_fid(&mut self, fid: u64) {
        self.register_fid_via(fid, false).await;
    }

    /// Like `register_fid`, but submits the registration to every live
    /// validator's mempool rather than only the first. Shard 0 then merges it
    /// no matter which validator proposes, so `wait_for_fid_on_block_engine`
    /// does not depend on validator 0 winning a shard-0 proposal.
    pub async fn register_fid_on_all_validators(&mut self, fid: u64) {
        self.register_fid_via(fid, true).await;
    }

    async fn register_fid_via(&mut self, fid: u64, all_validators: bool) {
        let signer = factory::signers::generate_signer();
        let address = factory::address::generate_random_address();

        let on_chain_events = vec![
            // Rolling grant date, not a fixed historical one: `StorageSlot::is_active` compares
            // `invalidate_at` against wall-clock `SystemTime::now()`, so a fixed grant ages out of
            // its validity window and the engine silently drops this fid's messages -- which
            // surfaces here as unrelated consensus timeouts. See `test_helper::default_storage_event`.
            factory::events_factory::create_rent_event_with_timestamp(
                fid,
                100,
                factory::time::current_timestamp(),
            ),
            factory::events_factory::create_signer_event(
                fid,
                signer.clone(),
                SignerEventType::Add,
                None,
                None,
            ),
            factory::events_factory::create_id_register_event(
                fid,
                IdRegisterEventType::Register,
                address.clone(),
                None,
            ),
        ];

        let nodes: Vec<&NodeForTest> = if all_validators {
            self.live_nodes().collect()
        } else {
            vec![self.first_live_node()]
        };
        for node in nodes {
            for event in on_chain_events.iter() {
                let result = node
                    .add_message(
                        MempoolMessage::OnchainEvent(event.clone()),
                        MempoolSource::Local,
                        None,
                    )
                    .await;

                assert!(
                    result.is_ok(),
                    "Failed to register FID {}: {:?}",
                    fid,
                    result.err()
                );
            }
        }

        self.test_fids.insert(fid, (signer, address));
    }

    pub async fn wait_for_fid(&self, fid: u64) -> Option<proto::OnChainEvent> {
        wait_for(
            || {
                if self
                    .live_nodes()
                    .all(|node| node.fid_registered(fid).is_some())
                {
                    return self.first_live_node().fid_registered(fid);
                }

                None
            },
            // 30s (not 15s): under `cargo llvm-cov` instrumentation on the slower CI runner,
            // propagation across a multi-node network can exceed 15s even though it's ~3s locally.
            tokio::time::Duration::from_secs(30),
            tokio::time::Duration::from_millis(100),
        )
        .await
    }

    pub async fn register_and_wait_for_fid(&mut self, fid: u64) -> Option<proto::OnChainEvent> {
        self.register_fid(fid).await;
        self.wait_for_fid(fid).await
    }

    /// Submits a fresh cast to validator 0 (or the first live one) over gRPC.
    /// Unlike the old in-process pre-seed loop, this exercises the
    /// `MempoolMessage::UserMessage` gossip path: only one node receives the
    /// message directly; the rest must learn about it via libp2p mempool gossip.
    pub async fn send_cast(&mut self, fid: u64, text: &str) -> proto::Message {
        let (signer, _) = self.test_fids.get(&fid).unwrap();
        let message = messages_factory::casts::create_cast_add(fid, text, None, Some(&signer));

        let result = self
            .first_live_node()
            .submit_message_via_grpc(message.clone())
            .await;
        assert!(
            result.is_ok(),
            "Failed to submit cast via gRPC (fid: {}, text: {}): {:?}",
            fid,
            text,
            result.err()
        );

        message
    }

    pub async fn send_user_data(
        &mut self,
        fid: u64,
        user_data_type: proto::UserDataType,
        value: String,
    ) -> proto::Message {
        let (signer, _) = self.test_fids.get(&fid).unwrap();
        let message = messages_factory::user_data::create_user_data_add(
            fid,
            user_data_type,
            &value,
            None,
            Some(&signer),
        );

        let result = self
            .first_live_node()
            .submit_message_via_grpc(message.clone())
            .await;
        assert!(
            result.is_ok(),
            "Failed to submit user data via gRPC (fid: {}, type: {:?}): {:?}",
            fid,
            user_data_type,
            result.err()
        );

        message
    }

    /// Like `register_fid`, but binds the FID's on-chain custody to a real
    /// Ethereum signer so KEY_ADD's EIP-712 recovery (which checks the
    /// recovered address against the on-chain custody) succeeds. Returns the
    /// generated Ed25519 signer so callers that need to sign non-gasless
    /// messages keep working.
    pub async fn register_fid_with_eth_custody(
        &mut self,
        fid: u64,
        custody: &alloy_signer_local::PrivateKeySigner,
    ) -> SigningKey {
        let signer = factory::signers::generate_signer();
        let address = custody.address().as_slice().to_vec();

        let on_chain_events = vec![
            // Rolling grant date -- see the note in `register_fid`.
            factory::events_factory::create_rent_event_with_timestamp(
                fid,
                100,
                factory::time::current_timestamp(),
            ),
            factory::events_factory::create_signer_event(
                fid,
                signer.clone(),
                SignerEventType::Add,
                None,
                None,
            ),
            factory::events_factory::create_id_register_event(
                fid,
                IdRegisterEventType::Register,
                address.clone(),
                None,
            ),
        ];

        for event in on_chain_events {
            let result = self
                .first_live_node()
                .add_message(
                    MempoolMessage::OnchainEvent(event),
                    MempoolSource::Local,
                    None,
                )
                .await;
            assert!(
                result.is_ok(),
                "Failed to register FID {} with eth custody: {:?}",
                fid,
                result.err()
            );
        }

        self.test_fids.insert(fid, (signer.clone(), address));
        signer
    }

    /// Polls until every validator's `shard_id` shard has the gasless key
    /// record for `(fid, pubkey)`. Used to wait out shard 0's BlockEvent
    /// reaching the rest of the shards via the BlockReceiver replay path.
    pub async fn wait_for_gasless_key_on_shard(
        &self,
        fid: u64,
        pubkey: &[u8; 32],
        shard_id: u32,
    ) -> Option<()> {
        let pubkey = *pubkey;
        wait_for(
            || {
                for node in self.live_nodes() {
                    let stores = node.shard_stores().get(&shard_id)?;
                    let txn = RocksDbTransactionBatch::new();
                    match get_gasless_key_record(&stores.db, &txn, fid, &pubkey) {
                        Ok(Some(_)) => continue,
                        _ => return None,
                    }
                }
                Some(())
            },
            tokio::time::Duration::from_secs(30),
            tokio::time::Duration::from_millis(100),
        )
        .await
    }

    /// Waits until every validator's shard 0 (BlockEngine) has merged the
    /// IdRegister event for `fid`. The existing `wait_for_fid` only checks
    /// user-shard `OnchainEventStore`s; KEY_ADD validation needs the
    /// BlockEngine's store (custody address recovery). This helper closes
    /// that gap.
    pub async fn wait_for_fid_on_block_engine(&self, fid: u64) -> Option<()> {
        wait_for(
            || {
                for node in self.live_nodes() {
                    let block_stores = node.block_stores();
                    match OnchainEventStore::get_id_register_event_by_fid(
                        &block_stores.onchain_event_store,
                        fid,
                        None,
                    ) {
                        Ok(Some(_)) => continue,
                        _ => return None,
                    }
                }
                Some(())
            },
            tokio::time::Duration::from_secs(30),
            tokio::time::Duration::from_millis(100),
        )
        .await
    }

    pub async fn wait_for_cast(&self, fid: u64, hash: Vec<u8>) -> Option<proto::Message> {
        wait_for(
            || {
                if self
                    .live_nodes()
                    .all(|node| node.cast_added(fid, hash.clone()).is_some())
                {
                    return self.first_live_node().cast_added(fid, hash.clone());
                }

                None
            },
            // 30s (not 15s): see wait_for_fid — instrumented CI runs are slower than local.
            tokio::time::Duration::from_secs(30),
            tokio::time::Duration::from_millis(100),
        )
        .await
    }

    /// gRPC-based variant of `wait_for_cast`: polls every live validator's gRPC
    /// `GetCast` endpoint until they all return the message. Verifies the gRPC
    /// read path in addition to consensus propagation.
    pub async fn wait_for_cast_via_grpc(&self, fid: u64, hash: Vec<u8>) -> Option<proto::Message> {
        let deadline = tokio::time::Instant::now() + tokio::time::Duration::from_secs(15);
        loop {
            let mut all_ok = true;
            let mut last_message: Option<proto::Message> = None;
            for node in self.live_nodes() {
                match node.get_cast_via_grpc(fid, hash.clone()).await {
                    Ok(msg) => {
                        last_message = Some(msg);
                    }
                    Err(_) => {
                        all_ok = false;
                        break;
                    }
                }
            }
            if all_ok && last_message.is_some() {
                return last_message;
            }
            if tokio::time::Instant::now() >= deadline {
                return None;
            }
            tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;
        }
    }

    pub async fn wait_for_user_data_via_grpc(
        &self,
        fid: u64,
        user_data_type: proto::UserDataType,
        hash: Vec<u8>,
    ) -> Option<proto::Message> {
        let deadline = tokio::time::Instant::now() + tokio::time::Duration::from_secs(15);
        loop {
            let mut all_ok = true;
            let mut last_message: Option<proto::Message> = None;
            for node in self.live_nodes() {
                match node.get_user_data_via_grpc(fid, user_data_type).await {
                    Ok(msg) if msg.hash == hash => {
                        last_message = Some(msg);
                    }
                    _ => {
                        all_ok = false;
                        break;
                    }
                }
            }
            if all_ok && last_message.is_some() {
                return last_message;
            }
            if tokio::time::Instant::now() >= deadline {
                return None;
            }
            tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;
        }
    }

    pub async fn wait_for_next_block_event(&self) -> Option<()> {
        let target_seqnum = self.max_block_event_seqnum() + 1;
        wait_for(
            || {
                for node in self.live_nodes() {
                    if node.block_stores().block_event_store.max_seqnum().unwrap() < target_seqnum {
                        return None;
                    }

                    for stores in node.shard_stores().values() {
                        if stores.block_event_store.max_seqnum().unwrap() < target_seqnum {
                            return None;
                        }
                    }
                }
                Some(())
            },
            tokio::time::Duration::from_secs(15),
            tokio::time::Duration::from_millis(100),
        )
        .await
    }

    pub async fn send_and_wait_for_cast(&mut self, fid: u64, text: &str) -> Option<proto::Message> {
        let message = self.send_cast(fid, text).await;
        self.wait_for_cast(fid, message.hash.clone()).await
    }

    pub async fn send_and_wait_for_user_data(
        &mut self,
        fid: u64,
        user_data_type: proto::UserDataType,
        value: String,
    ) -> Option<proto::Message> {
        let message = self.send_user_data(fid, user_data_type, value).await;
        self.wait_for_user_data_via_grpc(fid, user_data_type, message.hash.clone())
            .await
    }

    // Waits for all validator nodes to reach at least `height` blocks.
    pub async fn wait_for_block(&self, height: usize) -> Option<()> {
        self.wait_for_block_with_timeout(height, tokio::time::Duration::from_secs(15))
            .await
    }

    /// Like `wait_for_block`, but with a configurable budget — recovery tests
    /// that re-sync a stopped validator may need longer than the default 15s.
    pub async fn wait_for_block_with_timeout(
        &self,
        height: usize,
        timeout: tokio::time::Duration,
    ) -> Option<()> {
        wait_for(
            || {
                self.live_nodes()
                    .all(|node| node.num_blocks() >= height)
                    .then_some(())
            },
            timeout,
            tokio::time::Duration::from_millis(100),
        )
        .await
    }

    // Waits for all validator nodes to reach at least `height` blocks.
    pub async fn wait_for_shard_chunk(&self, shard_id: u32, height: usize) -> Option<()> {
        wait_for(
            || {
                self.live_nodes()
                    .all(|node| node.num_shard_chunks(shard_id) >= height)
                    .then_some(())
            },
            tokio::time::Duration::from_secs(15),
            tokio::time::Duration::from_millis(100),
        )
        .await
    }

    // Waits for all reader nodes to reach at least `height` blocks.
    pub async fn read_wait_for_block(&self, height: usize) -> Option<()> {
        wait_for(
            || {
                self.read_nodes
                    .iter()
                    .all(|node| node.num_blocks() >= height)
                    .then_some(())
            },
            tokio::time::Duration::from_secs(15),
            tokio::time::Duration::from_millis(100),
        )
        .await
    }

    pub async fn wait_for_next_block_on_all_shards(&self) {
        let next_block_height = self.max_block_height() + 1;
        self.wait_for_block(next_block_height).await.unwrap();

        for shard_id in 1..self.num_shards + 1 {
            let next_shard_height = self.max_shard_height(shard_id) + 1;
            self.wait_for_shard_chunk(shard_id, next_shard_height)
                .await
                .unwrap();
        }
    }

    // Waits for all read nodes to reach at least `height` for the specified shard.
    pub async fn read_wait_for_shard_chunk(&self, shard_id: u32, height: usize) -> Option<()> {
        wait_for(
            || {
                self.read_nodes
                    .iter()
                    .all(|node| node.num_shard_chunks(shard_id) >= height)
                    .then_some(())
            },
            tokio::time::Duration::from_secs(15),
            tokio::time::Duration::from_millis(100),
        )
        .await
    }

    // Waits for a username to be registered to a specific FID.
    pub async fn wait_for_username_registered_to_fid(
        &self,
        fid: u64,
        fname: String,
    ) -> Option<proto::UserNameProof> {
        wait_for(
            || {
                let all_have_proof = self.live_nodes().all(|node| {
                    if let Some(proof) = node.get_username_proof(fname.clone()) {
                        proof.fid == fid
                    } else {
                        false
                    }
                });

                if all_have_proof {
                    return self.first_live_node().get_username_proof(fname.clone());
                }

                None
            },
            tokio::time::Duration::from_secs(15),
            tokio::time::Duration::from_millis(100),
        )
        .await
    }
}

fn on_all_nodes<F>(network: &TestNetwork, f: F)
where
    F: Fn(&dyn Node, bool, usize) -> (),
{
    for (i, slot) in network.nodes.iter().enumerate() {
        if let Some(node) = slot.as_ref() {
            f(node, false, i);
        }
    }

    for (i, node) in network.read_nodes.iter().enumerate() {
        f(node, true, i);
    }
}

fn assert_network_has_messages(network: &TestNetwork, num_messages: usize) {
    on_all_nodes(network, |node, is_read, index| {
        assert!(
            node.total_messages() >= num_messages,
            "Node (read={}, idx={}) should have at least {} messages, but has {}",
            is_read,
            index,
            num_messages,
            node.total_messages()
        );
    });
}

fn assert_network_has_cast(network: &TestNetwork, fid: u64, hash: Vec<u8>) {
    on_all_nodes(network, |node, is_read, index| {
        assert!(
            node.cast_added(fid, hash.clone()).is_some(),
            "Node (read={}, idx={}) should have cast message with fid {} and hash {}, but it was not found",
            is_read,
            index,
            fid,
            hex::encode(hash.clone())
        );
    });
}

/// Determinism check: every committed block (and shard chunk) must be byte-identical
/// across all live validators. Catches HashMap-iteration order leaks, time-dependent
/// fields, and other sources of nondeterminism that would otherwise show up only as
/// state-hash mismatches in production.
fn assert_blocks_match_across_validators(network: &TestNetwork) {
    let live: Vec<&NodeForTest> = network.live_nodes().collect();
    if live.len() < 2 {
        return;
    }

    let common_block_height = live
        .iter()
        .map(|n| n.num_blocks())
        .min()
        .expect("at least one live node");

    for height in 1..=common_block_height as u64 {
        let mut reference: Option<(usize, Vec<u8>)> = None;
        for (i, node) in live.iter().enumerate() {
            let block = node
                .block_stores()
                .block_store
                .get_block_by_height(height)
                .unwrap_or_else(|e| {
                    panic!("validator {i} block_store error at height {height}: {e:?}")
                })
                .unwrap_or_else(|| panic!("validator {i} missing block at height {height}"));
            match &reference {
                None => reference = Some((i, block.hash.clone())),
                Some((ref_idx, ref_hash)) => assert_eq!(
                    &block.hash,
                    ref_hash,
                    "block hash mismatch at height {height}: validator {ref_idx} = {}, validator {i} = {}",
                    hex::encode(ref_hash),
                    hex::encode(&block.hash)
                ),
            }
        }
    }

    for shard_id in 1..=network.num_shards {
        let common_shard_height = live
            .iter()
            .map(|n| n.num_shard_chunks(shard_id))
            .min()
            .expect("at least one live node");

        for height in 1..=common_shard_height as u64 {
            let mut reference: Option<(usize, Vec<u8>)> = None;
            for (i, node) in live.iter().enumerate() {
                let chunk = node
                    .shard_stores()
                    .get(&shard_id)
                    .unwrap()
                    .shard_store
                    .get_chunk_by_height(height)
                    .unwrap_or_else(|e| {
                        panic!(
                            "validator {i} shard {shard_id} store error at height {height}: {e:?}"
                        )
                    })
                    .unwrap_or_else(|| {
                        panic!("validator {i} missing shard {shard_id} chunk at height {height}")
                    });
                match &reference {
                    None => reference = Some((i, chunk.hash.clone())),
                    Some((ref_idx, ref_hash)) => assert_eq!(
                        &chunk.hash,
                        ref_hash,
                        "shard {shard_id} chunk hash mismatch at height {height}: validator {ref_idx} = {}, validator {i} = {}",
                        hex::encode(ref_hash),
                        hex::encode(&chunk.hash)
                    ),
                }
            }
        }
    }
}

#[tokio::test]
async fn test_basic_consensus() {
    let _slot = test_slot().await;
    // Useful for debugging
    // let env_filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("warn"));
    // let _ = tracing_subscriber::fmt()
    //     .with_env_filter(env_filter)
    //     .try_init();

    let num_shards = 2;
    let mut network = TestNetwork::create(3, num_shards).await;
    network.start_validators().await;

    network.register_and_wait_for_fid(1000).await.unwrap();
    let cast = network
        .send_and_wait_for_cast(1000, "Hello, world")
        .await
        .unwrap();

    // Wait for nodes to reach the next block height
    network.wait_for_next_block_on_all_shards().await;

    assert_network_has_messages(&network, 1);
    // Assert that all nodes have the cast message
    assert_network_has_cast(&network, 1000, cast.hash.clone());
    assert_blocks_match_across_validators(&network);
}

#[tokio::test]
async fn test_live_at_consensus() {
    let _slot = test_slot().await;
    let num_shards = 2;
    let mut network = TestNetwork::create(3, num_shards).await;
    network.start_validators().await;

    network.register_and_wait_for_fid(1000).await.unwrap();
    let live_at = network
        .send_and_wait_for_user_data(
            1000,
            proto::UserDataType::LiveAt,
            "https://example.com/live".to_string(),
        )
        .await
        .unwrap();

    network.wait_for_next_block_on_all_shards().await;

    assert_network_has_messages(&network, 1);
    for node in network.live_nodes() {
        let message = node
            .get_user_data_via_grpc(1000, proto::UserDataType::LiveAt)
            .await
            .unwrap();
        assert_eq!(message.hash, live_at.hash);
    }
    assert_blocks_match_across_validators(&network);
}

#[tokio::test]
async fn test_basic_sync() {
    let _slot = test_slot().await;
    // Set up shard and validators
    let num_shards = 2;
    let mut network = TestNetwork::create(4, num_shards).await;

    // Start the first three nodes
    for i in 0..3 {
        network.start_validator_node(i).await;
    }

    network.register_and_wait_for_fid(1000).await.unwrap();
    let cast = network
        .send_and_wait_for_cast(1000, "Hello, world")
        .await
        .unwrap();

    network.wait_for_next_block_on_all_shards().await;

    assert_network_has_messages(&network, 1);

    // Add the node to the network and start producing blocks again.
    network.start_validator_node(3).await;

    // Wait for all nodes to reach the same block height
    let target_height = network.max_block_height();
    network.wait_for_block(target_height).await.unwrap();

    for shard_id in 1..num_shards + 1 {
        let target_height = network.max_shard_height(shard_id);
        network
            .wait_for_shard_chunk(shard_id, target_height)
            .await
            .unwrap();
    }

    assert_network_has_messages(&network, 1);
    // Assert that all nodes have the cast message
    assert_network_has_cast(&network, 1000, cast.hash.clone());
    assert_blocks_match_across_validators(&network);
}

#[tokio::test]
async fn test_read_node() {
    let _slot = test_slot().await;
    let num_shards = 2;
    let mut network = TestNetwork::create(3, num_shards).await;
    network.start_validators().await;

    network.register_and_wait_for_fid(1000).await.unwrap();
    let cast = network
        .send_and_wait_for_cast(1000, "Hello, world")
        .await
        .unwrap();

    // Wait for the next block to arrive on all nodes
    network.wait_for_next_block_on_all_shards().await;

    network.start_read_node().await;
    network.start_read_node().await;

    let target_height = network.max_block_height();
    assert!(
        network.read_wait_for_block(target_height).await.is_some(),
        "Read nodes did not reach the target block height"
    );

    for shard_id in 1..num_shards + 1 {
        let target_height = network.max_shard_height(shard_id);
        network
            .read_wait_for_shard_chunk(shard_id, target_height)
            .await
            .unwrap();
    }

    // Assert that all nodes have the cast message
    assert_network_has_cast(&network, 1000, cast.hash.clone());
}

/// End-to-end regression test for #865: a cast submitted to a read node's
/// mempool with `MempoolSource::RPC` (the same path `MyHubService::submit_message`
/// uses for client gRPC calls) must reach validators via mempool gossip and
/// land in a committed block. Before the fix, read nodes never subscribed to
/// MEMPOOL_TOPIC, so the read node's `gossip_message` re-broadcast was
/// publishing onto a topic it hadn't joined: validators could only receive
/// the message via libp2p-gossipsub fanout, and only if the read node had a
/// directly-connected mesh peer for the topic — neither guaranteed in
/// production deployments.
#[tokio::test]
async fn test_read_node_relays_rpc_submission_to_validators() {
    let _slot = test_slot().await;
    let num_shards = 2;
    let mut network = TestNetwork::create(3, num_shards).await;
    network.start_validators().await;

    let fid = 1042;
    network.register_and_wait_for_fid(fid).await.unwrap();
    network.wait_for_next_block_on_all_shards().await;

    network.start_read_node().await;

    // Make sure the read node has caught up to the validators before we submit
    // — otherwise the mempool's local-store duplicate check has nothing to
    // compare against, but more importantly we want to assert the post-sync
    // ingress path that real read-node clients actually use.
    let target_height = network.max_block_height();
    assert!(
        network.read_wait_for_block(target_height).await.is_some(),
        "read node did not catch up to validators before RPC submission"
    );

    let (signer, _) = network
        .test_fids
        .get(&fid)
        .expect("test fid was registered above")
        .clone();
    let cast = messages_factory::casts::create_cast_add(
        fid,
        "submitted via read node",
        None,
        Some(&signer),
    );

    let read_node = network.read_nodes.first().expect("read node started above");

    // Retry submission until validators commit the cast or the deadline
    // elapses. This tolerates the case where the read node's first publishes
    // happen before the gossipsub mesh with validators has fully formed —
    // those publishes are warn-logged and dropped by `SnapchainGossip::publish`
    // and never reach validators. Resubmissions are safe: both the read
    // node's `message_already_exists` check and the validator's own mempool
    // dedup short-circuit duplicates.
    let deadline = tokio::time::Instant::now() + tokio::time::Duration::from_secs(30);
    let received = loop {
        if tokio::time::Instant::now() >= deadline {
            break false;
        }
        let _ = read_node.submit_message_via_mempool(cast.clone()).await;

        if tokio::time::timeout(
            tokio::time::Duration::from_millis(500),
            network.wait_for_cast(fid, cast.hash.clone()),
        )
        .await
        .ok()
        .and_then(|r| r)
        .is_some()
        {
            break true;
        }
    };
    assert!(
        received,
        "cast submitted to read node was not committed by validators"
    );

    // Let read nodes catch up to the post-commit block height so the
    // network-wide assertion below covers them too.
    let target_height = network.max_block_height();
    network
        .read_wait_for_block(target_height)
        .await
        .expect("read nodes did not catch up after RPC-via-read-node commit");

    // Block and shard-chunk replication advance independently on read nodes, and
    // the cast lives in a shard chunk — not the block — so reaching the block
    // height alone doesn't guarantee the read node's cast store has been updated.
    // Wait for the shard chunks too before asserting (mirrors `test_read_node`);
    // otherwise the assertion races shard-chunk application and flakes under CI load.
    for shard_id in 1..num_shards + 1 {
        let target_height = network.max_shard_height(shard_id);
        network
            .read_wait_for_shard_chunk(shard_id, target_height)
            .await
            .expect("read nodes did not catch up to shard chunk after RPC-via-read-node commit");
    }

    assert_network_has_cast(&network, fid, cast.hash);
}

#[tokio::test]
async fn test_cross_shard_interactions() {
    let _slot = test_slot().await;
    let num_shards = 2;
    let mut network = TestNetwork::create(3, num_shards).await;
    network.start_validators().await;

    let first_fid = 20270;
    let second_fid = 211428;

    network.register_and_wait_for_fid(first_fid).await.unwrap();
    network.register_and_wait_for_fid(second_fid).await.unwrap();

    let router = ShardRouter {};
    // Ensure that the two fids are routed to different shards
    assert_ne!(
        router.route_fid(first_fid, num_shards),
        router.route_fid(second_fid, num_shards)
    );

    let fname = "erica";

    let transfer1 = proto::FnameTransfer {
        id: 43782,
        from_fid: 0,
        proof: Some(proto::UserNameProof {
            timestamp: 1741384226,
            name: fname.as_bytes().to_vec(),
            fid: second_fid,
            owner: hex::decode("2b4d92e7626c5fc56cb4641f6f758563de1f6bdc").unwrap(),
            signature: hex::decode("050b42fdda7b0a7309a1fb8a2cbc9a5f4bbf241aec74f53191f9665d9b9f572d4f452ac807911af7b6980219482d6f7fda7f99f23ab19c961b4701b9934fa2f91b").unwrap(),
            r#type: proto::UserNameType::UsernameTypeFname as i32,
        }),
    };

    let transfer2 = proto::FnameTransfer {
        id: 829595,
        from_fid: second_fid,
        proof: Some(proto::UserNameProof {
            timestamp: 1741384227,
            name: fname.as_bytes().to_vec(),
            fid: first_fid,
            owner: hex::decode("92ce59c18a97646e9a7e011653d8417d3a08bb2b").unwrap(),
            signature: hex::decode("00c3601c515edffe208e7128f47f89c2fb7b8e0beaaf615158305ddf02818a71679a8e7062503be59a19d241bd0b47396a3c294cfafd0d5478db1ae8249463bd1c").unwrap(),
            r#type: proto::UserNameType::UsernameTypeFname as i32,
        }),
    };

    let node = network.nodes[0].as_ref().unwrap();

    node.add_message(
        MempoolMessage::FnameTransfer(transfer1),
        MempoolSource::Local,
        None,
    )
    .await
    .unwrap();

    node.add_message(
        MempoolMessage::FnameTransfer(transfer2),
        MempoolSource::Local,
        None,
    )
    .await
    .unwrap();

    // Wait for the proof by fname + fid to exist
    network
        .wait_for_username_registered_to_fid(first_fid, fname.to_string())
        .await
        .unwrap();
}

#[tokio::test]
async fn test_decoupling_shard_0_from_other_shards() {
    let _slot = test_slot().await;
    let num_shards = 2;
    let mut network = TestNetwork::create(3, num_shards).await;
    network.start_validators().await;

    // Register some data to both shards to make sure the setup is working
    let first_fid = 20270;
    let second_fid = 211428;

    network.register_and_wait_for_fid(first_fid).await.unwrap();
    network.register_and_wait_for_fid(second_fid).await.unwrap();

    // Corrupt the trie for both shards on one of the nodes so consensus halts on shards 1 and 2.
    for stores in network.nodes[0]
        .as_mut()
        .unwrap()
        .node
        .shard_stores
        .values_mut()
    {
        let mut txn = RocksDbTransactionBatch::new();
        let message = messages_factory::casts::create_cast_add(123455, "hi", None, None);
        stores
            .trie
            .insert(
                &merkle_trie::Context::new(),
                &stores.db,
                &mut txn,
                vec![&TrieKey::for_message(&message)[0]],
            )
            .unwrap();
        stores.db.commit(txn).unwrap();
    }

    let mut max_shard_height = 0;
    for stores in network.nodes[0].as_ref().unwrap().shard_stores().values() {
        max_shard_height = max_shard_height.max(stores.shard_store.max_block_number().unwrap());
    }

    // Make sure that shard 0 proceeds to a height beyond the last shard chunk successfully produced for the purpose of testing that shard 0 works even if other shards are down.
    // Bumped timeout — node 0 recovering block production around two corrupted shards is slower under coverage instrumentation than the 15s default.
    network
        .wait_for_block_with_timeout(
            max_shard_height as usize + 4,
            tokio::time::Duration::from_secs(30),
        )
        .await
        .unwrap();

    let last_block = network.nodes[0]
        .as_ref()
        .unwrap()
        .block_stores()
        .block_store
        .get_last_block()
        .unwrap()
        .unwrap();
    let last_shard_witnesses = last_block.shard_witness.unwrap().shard_chunk_witnesses;
    assert_eq!(last_shard_witnesses.len() as u32, num_shards);

    let previous_block = network.nodes[0]
        .as_ref()
        .unwrap()
        .block_stores()
        .block_store
        .get_block_by_height(last_block.header.unwrap().height.unwrap().block_number - 1)
        .unwrap()
        .unwrap();
    let prev_shard_witnesses = previous_block.shard_witness.unwrap().shard_chunk_witnesses;
    assert_eq!(last_shard_witnesses, prev_shard_witnesses);
}

#[tokio::test]
async fn test_cross_shard_communication() {
    let _slot = test_slot().await;
    let num_shards = 2;
    let mut network = TestNetwork::create(3, num_shards).await;
    network.start_validators().await;

    network.wait_for_next_block_event().await.unwrap();
    network.wait_for_next_block_event().await.unwrap();

    assert!(network.max_block_event_seqnum() >= network.max_block_height() as u64 / 5);
}

/// Crash a single validator after the network has been producing blocks, verify
/// the surviving 3-of-4 supermajority continues consensus, then bring the
/// validator back from a fresh DB and assert it catches up via consensus sync.
#[tokio::test]
async fn test_validator_crash_and_recovery() {
    let _slot = test_slot().await;
    let num_shards = 1;
    let mut network = TestNetwork::create(4, num_shards).await;
    network.start_validators().await;

    network.register_and_wait_for_fid(1000).await.unwrap();
    let cast1 = network
        .send_and_wait_for_cast(1000, "before crash")
        .await
        .unwrap();

    network.wait_for_next_block_on_all_shards().await;
    let height_at_crash = network.max_block_height();

    // Stop validator 0. Surviving voting power is 3/4, comfortably above the
    // 2/3 BFT threshold, so consensus must keep advancing.
    network.stop_validator_node(0).await;

    let cast2 = network.send_cast(1000, "during outage").await;
    // wait_for_cast iterates only live nodes (slot 0 is None), so this asserts
    // the 3 survivors merged the cast.
    network
        .wait_for_cast(1000, cast2.hash.clone())
        .await
        .expect("survivors did not merge cast2");

    // Survivors must continue producing blocks past the height we observed
    // before the crash. Bumped timeout — sync over fresh peers may need it.
    network
        .wait_for_block_on_subset(
            &[1, 2, 3],
            height_at_crash + 2,
            tokio::time::Duration::from_secs(30),
        )
        .await
        .expect("survivors did not advance after crash");

    // Bring the crashed validator back up against a fresh tempdir DB. It rejoins
    // with the same keypair (and therefore validator-set identity) and must
    // catch up via consensus sync — this exercises the warm-discovery + sync
    // path that production hits on every replacement deploy.
    network.restart_validator_node(0).await;

    let target = network.max_block_height();
    network
        .wait_for_block_with_timeout(target, tokio::time::Duration::from_secs(60))
        .await
        .expect("restarted validator did not catch up");

    // Both casts should now be visible everywhere (the second one was missed
    // during downtime and is recovered through sync). `wait_for_cast` polls
    // until ALL live nodes — including the freshly restarted validator 0 —
    // surface the cast: catching up the chain header and replaying user
    // messages into the cast store can lag the height assertion above by a
    // few hundred ms, so we use a poll instead of an immediate assertion.
    network
        .wait_for_cast(1000, cast1.hash.clone())
        .await
        .expect("restarted validator did not surface cast1 (pre-crash)");
    network
        .wait_for_cast(1000, cast2.hash.clone())
        .await
        .expect("restarted validator did not surface cast2 (during outage)");
    assert_blocks_match_across_validators(&network);
}

/// Pause a validator while preserving its on-disk state, advance the network,
/// then resume the same validator against the original RocksDBs. Verifies WAL
/// replay + state recovery — the path production hits on every restart-in-place.
#[tokio::test]
async fn test_warm_restart() {
    let _slot = test_slot().await;
    let num_shards = 1;
    // 4 validators so that pausing one leaves 3 surviving (75%, comfortably
    // above 2/3). 3-validator network with one paused only has 2/3 *exactly*,
    // which is below Tendermint's strict-majority threshold and stalls.
    let mut network = TestNetwork::create(4, num_shards).await;
    network.start_validators().await;

    network.register_and_wait_for_fid(1000).await.unwrap();
    let cast1 = network
        .send_and_wait_for_cast(1000, "before pause")
        .await
        .unwrap();
    network.wait_for_next_block_on_all_shards().await;
    let messages_before = network.first_live_node().total_messages();

    // Pause validator 1 with `keep_db_on_drop: true` so RocksDB survives the
    // drop. The remaining three validators (3/4 = 75%) keep producing.
    let (global_dir, shards_dir) = network.pause_validator_node(1).await;

    let cast2 = network
        .send_and_wait_for_cast(1000, "during pause")
        .await
        .unwrap();
    network.wait_for_next_block_on_all_shards().await;

    // Re-create validator 1 against the preserved data dirs. After resume, it
    // must replay its WAL, sync the missed window, and converge on the same
    // total_messages count as the never-paused validators.
    network
        .resume_validator_node(1, global_dir, shards_dir)
        .await;

    let target = network.max_block_height();
    network
        .wait_for_block_with_timeout(target, tokio::time::Duration::from_secs(60))
        .await
        .expect("resumed validator did not catch up");

    network
        .wait_for_cast(1000, cast1.hash.clone())
        .await
        .expect("resumed validator did not surface cast1");
    network
        .wait_for_cast(1000, cast2.hash.clone())
        .await
        .expect("resumed validator did not surface cast2");

    let resumed = network.nodes[1].as_ref().unwrap();
    assert!(
        resumed.total_messages() >= messages_before,
        "resumed validator should retain at least the pre-pause message count"
    );
    assert_blocks_match_across_validators(&network);
}

/// Subscribe to the gRPC HubEvent stream on validator 1, submit a cast on
/// validator 0, and assert the corresponding `MERGE_MESSAGE` event is delivered
/// over the wire within budget.
#[tokio::test]
async fn test_subscribe_stream() {
    let _slot = test_slot().await;
    use futures::StreamExt;
    let num_shards = 1;
    let mut network = TestNetwork::create(2, num_shards).await;
    network.start_validators().await;

    network.register_and_wait_for_fid(1001).await.unwrap();

    // Open the subscribe stream on validator 1 — explicitly NOT the validator
    // we'll submit to, so the test exercises gossip + per-shard hub-event fanout.
    let mut subscriber = network.nodes[1].as_ref().unwrap().client().await;
    let stream = subscriber
        .subscribe(Request::new(SubscribeRequest {
            event_types: vec![HubEventType::MergeMessage as i32],
            from_id: None,
            shard_index: None,
        }))
        .await
        .expect("subscribe RPC failed")
        .into_inner();

    // Submit a cast on validator 0.
    let cast = network.send_cast(1001, "subscribe-me").await;

    // Walk the stream until we either see the matching merge event or the
    // budget expires. We tolerate other event types arriving first.
    let target_hash = cast.hash.clone();
    let mut stream = stream;
    let found = tokio::time::timeout(tokio::time::Duration::from_secs(20), async {
        while let Some(event) = stream.next().await {
            let event = event.expect("stream returned an error");
            if event.r#type == HubEventType::MergeMessage as i32 {
                if let Some(proto::hub_event::Body::MergeMessageBody(body)) = event.body {
                    if let Some(message) = body.message {
                        if message.hash == target_hash {
                            return true;
                        }
                    }
                }
            }
        }
        false
    })
    .await
    .expect("did not receive merge_message event before timeout");
    assert!(
        found,
        "subscribe stream ended before delivering the cast event"
    );
}

/// Submit a mix of valid and signature-corrupted casts via gRPC. The invalid
/// ones must be rejected at the boundary; the valid ones must still land in
/// blocks; consensus must keep advancing through the spam.
#[tokio::test]
async fn test_mempool_invalid_message_isolation() {
    let _slot = test_slot().await;
    let num_shards = 1;
    let mut network = TestNetwork::create(3, num_shards).await;
    network.start_validators().await;

    network.register_and_wait_for_fid(1002).await.unwrap();
    let (signer, _) = network.test_fids.get(&1002).unwrap().clone();

    let num_invalid = 200;
    let num_valid = 10;

    // Build valid casts first (each gets a unique text so hashes differ).
    let valid_casts: Vec<proto::Message> = (0..num_valid)
        .map(|i| {
            messages_factory::casts::create_cast_add(
                1002,
                &format!("valid-{i}"),
                None,
                Some(&signer),
            )
        })
        .collect();

    // Build invalid casts by flipping one signature byte. Each is a separate
    // valid-looking message that fails signature verification at the boundary.
    let invalid_casts: Vec<proto::Message> = (0..num_invalid)
        .map(|i| {
            let mut msg = messages_factory::casts::create_cast_add(
                1002,
                &format!("invalid-{i}"),
                None,
                Some(&signer),
            );
            if !msg.signature.is_empty() {
                msg.signature[0] ^= 0x01;
            }
            msg
        })
        .collect();

    let target = network.first_live_node();

    // Submit invalid first to make sure the spam doesn't starve valid traffic.
    // Assert on the gRPC `Code` (not just `is_err`) so a transport / timeout
    // failure won't silently masquerade as a validation rejection.
    for msg in &invalid_casts {
        let result = target.submit_message_via_grpc(msg.clone()).await;
        let status = result.expect_err(&format!(
            "invalid cast was accepted by submit_message: hash={}",
            hex::encode(&msg.hash)
        ));
        assert_eq!(
            status.code(),
            tonic::Code::InvalidArgument,
            "invalid cast should fail with InvalidArgument, got {:?}: {}",
            status.code(),
            status.message()
        );
    }

    for msg in &valid_casts {
        let result = target.submit_message_via_grpc(msg.clone()).await;
        assert!(
            result.is_ok(),
            "valid cast was rejected by submit_message: {:?}",
            result.err()
        );
    }

    // All valid casts must land on every node within the standard budget.
    for msg in &valid_casts {
        network
            .wait_for_cast(1002, msg.hash.clone())
            .await
            .unwrap_or_else(|| {
                panic!(
                    "valid cast did not propagate to all validators: hash={}",
                    hex::encode(&msg.hash)
                )
            });
    }

    // Consensus must still be advancing — i.e. the spam didn't stall the
    // proposers. wait_for_next_block_on_all_shards completes only if every
    // live validator advances to a new height + new chunk per shard.
    network.wait_for_next_block_on_all_shards().await;
}

/// Configure two validator sets for shard 1 — set0 effective at genesis with
/// validators [0,1,2,3], set1 effective at shard-height H with validators
/// [0,1,2] (drops validator 3). After enough chunks past H, validator 3's
/// commit signatures on shard 1 stop appearing. Verifies the per-shard
/// `effective_at` rotation is honored end-to-end.
///
/// Why a shrinking set rather than a rotation: introducing a brand-new
/// validator mid-flight requires the malachite consensus actors on the
/// existing validators to discover the new one's gossipsub mesh state right
/// at the rotation height — a flaky race in CI. Dropping a validator that's
/// already participating exercises the same `effective_at` codepath and is
/// reliable to test.
///
/// Block-level consensus (shard 0) is intentionally NOT rotated — the harness
/// defaults `shard_ids: vec![]` to `(1..=num_shards)`, so shard 0 stays on the
/// genesis set and continues producing blocks while shard 1 rotates.
#[tokio::test]
async fn test_validator_set_rotation() {
    let _slot = test_slot().await;
    let num_shards = 1;
    let rotation_height: u64 = 5;

    let validator_sets = vec![
        ValidatorSetConfig {
            effective_at: 0,
            validator_public_keys: vec![
                "idx:0".into(),
                "idx:1".into(),
                "idx:2".into(),
                "idx:3".into(),
            ],
            shard_ids: vec![],
        },
        ValidatorSetConfig {
            effective_at: rotation_height,
            validator_public_keys: vec!["idx:0".into(), "idx:1".into(), "idx:2".into()],
            shard_ids: vec![],
        },
    ];

    let mut network = TestNetwork::create_with_validator_sets(4, num_shards, validator_sets).await;
    network.start_validators().await;

    // Wait for shard 1 to advance well past the rotation height so we have
    // enough post-rotation chunks to assert on.
    network
        .wait_for_shard_chunk(1, (rotation_height + 5) as usize)
        .await
        .expect("shard 1 did not advance past rotation height");

    let v3_pub = network.keypairs[3].public().to_bytes().to_vec();

    // Use validator 0 as the canonical reader; determinism across validators
    // is asserted elsewhere.
    let reader = network.first_live_node();
    let shard_store = &reader.shard_stores().get(&1).unwrap().shard_store;
    let max_shard_height = shard_store.max_block_number().unwrap();

    let mut v3_signed_before_rotation = 0;
    let mut v3_signed_after_rotation = 0;

    for height in 1..=max_shard_height {
        let chunk = match shard_store.get_chunk_by_height(height).unwrap() {
            Some(c) => c,
            None => continue,
        };
        let commits = match chunk.commits.as_ref() {
            Some(c) => c,
            None => continue,
        };
        let signed_by_v3 = commits.signatures.iter().any(|s| s.signer == v3_pub);
        if height < rotation_height && signed_by_v3 {
            v3_signed_before_rotation += 1;
        }
        if height >= rotation_height && signed_by_v3 {
            v3_signed_after_rotation += 1;
        }
    }

    assert!(
        v3_signed_before_rotation > 0,
        "validator 3 was supposed to sign shard 1 chunks before rotation height {rotation_height}, but never did — this means the test is silently asserting a tautology"
    );
    assert_eq!(
        v3_signed_after_rotation, 0,
        "validator 3 should not sign shard 1 chunks at or after rotation height {rotation_height}, but signed {v3_signed_after_rotation}"
    );
}

/// HTTP server end-to-end: stand up the production HTTP layer (axum/hyper +
/// `start_http_server` helper) on top of a small validator network, then drive
/// it with `reqwest`. Exercises the Tokio `TcpListener` path that the in-process
/// `http_server_test.rs` unit tests skip.
#[tokio::test]
async fn test_http_server_smoke() {
    let _slot = test_slot().await;
    use snapchain::network::http_server::{
        spawn_http_server, Config as HttpConfig, HubHttpServiceImpl,
    };

    let num_shards = 1;
    // 3 validators — single-validator + single-shard runs sometimes commit a
    // block before any shard chunk is ready, which trips the harness's
    // `chunks_count == num_shards` invariant in the block-validation spawn.
    let mut network = TestNetwork::create(3, num_shards).await;
    network.start_validators().await;

    network.register_and_wait_for_fid(2000).await.unwrap();
    let cast = network
        .send_and_wait_for_cast(2000, "http-test")
        .await
        .unwrap();

    let http_port = get_available_port();
    let listener = tokio::net::TcpListener::bind(format!("{HOST_FOR_TEST}:{http_port}"))
        .await
        .expect("bind http listener");
    let http_service = HubHttpServiceImpl {
        service: network.first_live_node().hub_service(),
    };
    let listener = snapchain::network::api_listener::ApiListener::new(
        listener,
        &snapchain::network::api_listener::Config::default(),
        "http",
        None,
    );
    let _http_handle = spawn_http_server(
        listener,
        http_service,
        HttpConfig::default(),
        std::sync::Arc::new(snapchain::network::mesh::nodes::NodeRegistry::builtin()),
    );

    // Tiny settle delay so the spawned accept loop is ready before the first request.
    tokio::time::sleep(tokio::time::Duration::from_millis(50)).await;

    let base = format!("http://{HOST_FOR_TEST}:{http_port}");
    // reqwest panics without a process-wide rustls provider.
    let _ =
        rustls::crypto::CryptoProvider::install_default(rustls::crypto::ring::default_provider());
    let client = reqwest::Client::new();

    // /v1/info — sanity-check that we get a 200 with the expected shard count.
    let info = client
        .get(format!("{base}/v1/info"))
        .send()
        .await
        .expect("GET /v1/info failed");
    assert_eq!(info.status(), reqwest::StatusCode::OK, "/v1/info status");
    let info_json: serde_json::Value = info.json().await.expect("/v1/info json");
    // The HTTP layer serializes responses with camelCase, so `num_shards` from
    // the underlying `InfoResponse` lands as `numShards` in JSON.
    assert_eq!(
        info_json["numShards"].as_u64(),
        Some(num_shards as u64),
        "/v1/info numShards mismatch: {info_json}"
    );

    // /v1/mesh/ui — the dashboard shell is served ungated (it carries no mesh
    // data; the data it fetches is admin-gated). Should return the HTML page.
    let ui = client
        .get(format!("{base}/v1/mesh/ui"))
        .send()
        .await
        .expect("GET /v1/mesh/ui failed");
    assert_eq!(ui.status(), reqwest::StatusCode::OK, "/v1/mesh/ui status");
    assert_eq!(
        ui.headers()
            .get("content-type")
            .and_then(|v| v.to_str().ok()),
        Some("text/html; charset=utf-8"),
        "/v1/mesh/ui content-type"
    );
    let ui_body = ui.text().await.expect("/v1/mesh/ui body");
    assert!(ui_body.contains("Snapchain"), "/v1/mesh/ui body");

    // /v1/castById — pull back the cast we previously submitted via gRPC. Hash
    // is sent hex-encoded with the 0x prefix per the JSON encoding the HTTP
    // layer expects.
    let hash_hex = format!("0x{}", hex::encode(&cast.hash));
    let by_id = client
        .get(format!("{base}/v1/castById"))
        .query(&[("fid", "2000"), ("hash", hash_hex.as_str())])
        .send()
        .await
        .expect("GET /v1/castById failed");
    assert_eq!(
        by_id.status(),
        reqwest::StatusCode::OK,
        "/v1/castById status"
    );
    let cast_json: serde_json::Value = by_id.json().await.expect("/v1/castById json");
    assert_eq!(
        cast_json["hash"].as_str(),
        Some(hash_hex.as_str()),
        "/v1/castById returned a different hash: {cast_json}"
    );

    // Drive the per-connection error branch in `spawn_http_server`: connect a
    // raw TCP socket, write a partial HTTP request line, and close the
    // connection. Hyper's `serve_connection` returns Err on the unexpected
    // EOF, which exercises the `error!("Error serving connection: ...")`
    // log path that's otherwise unreachable from the happy-path requests
    // above. (Diff-coverage was flagging this branch as missing.)
    {
        use tokio::io::AsyncWriteExt;
        let mut stream = tokio::net::TcpStream::connect(format!("{HOST_FOR_TEST}:{http_port}"))
            .await
            .expect("connect raw socket");
        let _ = stream.write_all(b"GET ").await;
        drop(stream);
        // Give the spawned per-connection task a moment to log the error.
        tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;
    }
}

/// Partition a 5-validator network into A=[0,1,2,3] (4/5 = 80%, > 2/3
/// supermajority) and B=[4] (1/5, far below). A side must keep advancing and
/// accept new casts; B side must NOT make progress on its own. Healing the
/// partition restores convergence across all 5 validators.
///
/// 3-of-5 (60%) is *not* a supermajority — Tendermint requires strictly more
/// than 2/3 of voting power, i.e. at least 4 of 5 here.
#[tokio::test]
async fn test_network_partition() {
    let _slot = test_slot().await;
    let num_shards = 1;
    let mut network = TestNetwork::create(5, num_shards).await;
    network.start_validators().await;

    // Let the network warm up so we have a baseline height shared by everyone.
    network.register_and_wait_for_fid(1003).await.unwrap();
    network
        .send_and_wait_for_cast(1003, "before partition")
        .await
        .unwrap();
    network.wait_for_next_block_on_all_shards().await;
    let baseline_height = network.max_block_height();

    // Drop gossip across the partition boundary on both sides — symmetric block.
    network.partition_validators(&[0, 1, 2, 3], &[4]);

    // Side A (4 validators, 80% voting power, > 2/3) must keep producing blocks
    // and accept submissions. We submit on node 0 (an A-side member) and verify
    // the A nodes each see the cast.
    let signer = network.test_fids.get(&1003).unwrap().0.clone();
    let cast_a = messages_factory::casts::create_cast_add(1003, "a-side", None, Some(&signer));
    network.nodes[0]
        .as_ref()
        .unwrap()
        .submit_message_via_grpc(cast_a.clone())
        .await
        .expect("A-side submit failed");

    network
        .wait_for_cast_on_subset(
            &[0, 1, 2, 3],
            1003,
            cast_a.hash.clone(),
            tokio::time::Duration::from_secs(45),
        )
        .await
        .expect("A-side did not converge on its own cast");

    // Snapshot B's height — alone with 1/5 voting power, it cannot reach quorum.
    let b_height_before = network.block_height_at(4);
    tokio::time::sleep(tokio::time::Duration::from_secs(5)).await;
    let b_height_after = network.block_height_at(4);
    assert!(
        b_height_after <= b_height_before + 1,
        "B side should not advance more than the in-flight commit (before={b_height_before}, after={b_height_after})"
    );

    // Heal the partition. Both casts (the pre-partition one and the A-side one)
    // must converge on every validator within the recovery budget.
    network.heal_partition();

    let target = network.max_block_height().max(baseline_height + 3);
    network
        .wait_for_block_with_timeout(target, tokio::time::Duration::from_secs(60))
        .await
        .expect("network did not converge after healing partition");

    network
        .wait_for_cast(1003, cast_a.hash.clone())
        .await
        .expect("partition heal did not propagate the A-side cast to B");
    assert_blocks_match_across_validators(&network);
}

// NEYN-10626 — full-consensus smoke tests for the gasless-key cross-shard
// propagation model. The pure multi-engine variant lives in
// `src/storage/store/cross_shard_gasless_test.rs`; these versions prove the
// same flow survives mempool routing, consensus, and the production
// BlockReceiver replay path on a real validator network. The two cases:
//   * `test_gasless_key_add_propagates_through_consensus_same_shard` — both
//     FIDs hash to the same user shard; cast validates via the replayed
//     gasless record.
//   * `test_gasless_key_add_propagates_through_consensus_cross_shard` — the
//     even-fid-registered-by-odd-fid scenario. Locks in `merge_key_add`'s
//     `is_replay = true` short-circuit (skips the request_fid IdRegister
//     lookup that's the BlockEngine's job) so the gasless record still
//     materializes on the user's home shard.
//
// Both tests run with `TestNetwork::create(1, 2)` — a single validator and
// two user shards. We cranked the validator count down from 3 to 1 to shave
// test time (~10s → ~6s for the pair); these tests exercise routing and
// replay, not consensus dynamics, so a quorum buys nothing. Confirmed
// locally that they also pass with the full 3-validator BFT setup, so
// raising it back is safe if anything regresses on the single-node path.
//
// TODO: if more cross-shard integration tests land here, extract `TestNetwork`
// (and the gasless-specific helpers `register_fid_with_eth_custody`,
// `wait_for_fid_on_block_engine`, `wait_for_gasless_key_on_shard`) into a
// shared `tests/common/` module and move the gasless e2e tests into their
// own file (e.g. `tests/cross_shard_e2e_test.rs`). They're not consensus
// tests — they run on a single validator and exercise routing + replay —
// so they don't really belong alongside `test_basic_consensus`,
// `test_basic_sync`, etc. Worth doing once the count grows past ~3.

async fn run_gasless_key_consensus_smoke(
    network: &mut TestNetwork,
    num_shards: u32,
    fid: u64,
    request_fid: u64,
) -> (Vec<u8>, [u8; 32], proto::Message) {
    let fid_custody = alloy_signer_local::PrivateKeySigner::random();
    // If fid == request_fid we must use the same on-chain custody so the
    // KEY_ADD's recovered request-signer matches.
    let app_custody = if fid == request_fid {
        fid_custody.clone()
    } else {
        alloy_signer_local::PrivateKeySigner::random()
    };
    let gasless = factory::signers::generate_signer();
    let gasless_pubkey: [u8; 32] = gasless.verifying_key().to_bytes();

    network
        .register_fid_with_eth_custody(fid, &fid_custody)
        .await;
    network.wait_for_fid(fid).await.unwrap();
    network
        .wait_for_fid_on_block_engine(fid)
        .await
        .expect("FID custody must reach shard 0 before KEY_ADD validation");
    if request_fid != fid {
        network
            .register_fid_with_eth_custody(request_fid, &app_custody)
            .await;
        network.wait_for_fid(request_fid).await.unwrap();
        network
            .wait_for_fid_on_block_engine(request_fid)
            .await
            .expect("REQUEST_FID custody must reach shard 0 before KEY_ADD validation");
    }

    let timestamp = messages_factory::farcaster_time();
    let key_add = messages_factory::keys::create_key_add(
        fid,
        &fid_custody,
        request_fid,
        &app_custody,
        &gasless,
        vec![MessageType::CastAdd],
        3600,
        1,
        timestamp + 1_000_000,
        Some(timestamp),
    );

    // KEY_ADD always routes to shard 0 via `routing::route_message`. Push to
    // every node's mempool so whichever validator wins the proposer slot
    // already has the message.
    for node in network.live_nodes() {
        node.add_message(
            MempoolMessage::UserMessage(key_add.clone()),
            MempoolSource::Local,
            None,
        )
        .await
        .unwrap();
    }

    let router = routing::ShardRouter {};
    let cast_shard = router.route_fid(fid, num_shards);
    network
        .wait_for_gasless_key_on_shard(fid, &gasless_pubkey, cast_shard)
        .await
        .expect("gasless record must propagate to FID's home shard via real BlockEvent");

    let cast = messages_factory::casts::create_cast_add(
        fid,
        "hello from full-consensus gasless",
        Some(timestamp + 2),
        Some(&gasless),
    );
    for node in network.live_nodes() {
        node.add_message(
            MempoolMessage::UserMessage(cast.clone()),
            MempoolSource::Local,
            None,
        )
        .await
        .unwrap();
    }
    network
        .wait_for_cast(fid, cast.hash.clone())
        .await
        .expect("cast signed by gasless key must merge once shard sees the key");

    let cast_hash = cast.hash.clone();
    (cast_hash, gasless_pubkey, cast)
}

#[tokio::test]
async fn test_gasless_key_add_propagates_through_consensus_same_shard() {
    let _slot = test_slot().await;
    // To debug, uncomment:
    // let env_filter = tracing_subscriber::EnvFilter::try_from_default_env()
    //     .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("warn"));
    // let _ = tracing_subscriber::fmt().with_env_filter(env_filter).try_init();

    let num_shards = 2;
    let mut network = TestNetwork::create(1, num_shards).await;
    network.start_validators().await;

    // ShardRouter (sha256 of the FID-as-u32, see `routing.rs` and the
    // `FidOnDisk = u32` alias in `core::types`) on num_shards=2 sends FID
    // 1001 to shard 1. Reusing the same FID for `request_fid` keeps both
    // IdRegister lookups on the same shard.
    let fid: u64 = 1001;
    let (cast_hash, _, _) =
        run_gasless_key_consensus_smoke(&mut network, num_shards, fid, fid).await;
    assert_network_has_cast(&network, fid, cast_hash);
}

// Cross-shard KEY_ADD: the user's FID and the SignedKeyRequest's
// `request_fid` hash to different user shards via `ShardRouter`
// (`FidOnDisk = u32`):
//   * even FID 1000 → shard 1
//   * odd  FID 1003 → shard 2
//
// The KEY_ADD merges on shard 0 because the BlockEngine has both FIDs'
// IdRegister events (mempool routes OnchainEvents to `vec![0, fid_shard]`).
// The emitted BlockEvent then replays on shards 1 and 2. On the user's home
// shard (1), `merge_key_add` is called with `is_replay = true`
// (`storage::store::account::gasless_key_merge.rs`), which skips the
// `request_fid` IdRegister lookup. That lookup is the BlockEngine's job;
// re-running it on every shard would falsely reject the BlockEvent whenever
// `request_fid` lives on a different user shard than the user's FID.
#[tokio::test]
async fn test_gasless_key_add_propagates_through_consensus_cross_shard() {
    let _slot = test_slot().await;
    // To debug, uncomment:
    // let env_filter = tracing_subscriber::EnvFilter::try_from_default_env()
    //     .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("warn"));
    // let _ = tracing_subscriber::fmt().with_env_filter(env_filter).try_init();

    let num_shards = 2;
    let mut network = TestNetwork::create(1, num_shards).await;
    network.start_validators().await;

    let fid: u64 = 1000;
    let request_fid: u64 = 1003;
    let (cast_hash, _, _) =
        run_gasless_key_consensus_smoke(&mut network, num_shards, fid, request_fid).await;
    assert_network_has_cast(&network, fid, cast_hash);
}

// ----- Mesh self-heal tests -----------------------------------------------
//
// These tests exercise the boot one-shot and periodic self-heal sweep added
// for the post-restart consensus mesh degradation fix. They verify the
// RECOVERY CODE PATHS are wired correctly — not that the underlying
// libp2p-gossipsub `other_established > 0` race is reproduced (that needs a
// synthetic harness with controllable libp2p internals; out of scope here).
//
// What these tests cover:
//   * Direct-peers config flows from TestNetwork into SnapchainGossip.
//   * The boot one-shot fires once per process for each validator that has
//     `direct_peers` set and sees its first direct-peer connection.
//   * Restart with direct_peers configured doesn't deadlock or stall the
//     network — the existing crash/recovery semantics still hold.
//
// What these tests do NOT cover:
//   * The QUIC keep-alive starvation that triggers the bug in production
//     (Changes A+B address that; reproducing it in-test would require
//     artificial worker-pool exhaustion).
//   * The libp2p `other_established` race itself (would need a synthetic
//     two-node harness with namespace/veth network control).

/// Smoke test: wire up a 2-validator network with each validator listing the
/// other in `direct_peers`. Once both have connected, both validators must
/// have flipped `boot_resub_done` to true, and the cycle must have only
/// fired once each (not on every reconnect).
#[tokio::test]
async fn test_boot_resub_one_shot_fires_on_direct_peer_connect() {
    let _slot = test_slot().await;
    let num_shards = 1;
    let mut network = TestNetwork::create(2, num_shards).await;
    network.enable_all_to_all_direct_peers();
    network.start_validators().await;

    // Wait until both validators have observed the boot one-shot fire.
    // Polling rather than relying on a fixed sleep: gossip dial + handshake
    // timing is non-deterministic across CI hosts.
    let observed = wait_for(
        || {
            let v0 = network.nodes[0].as_ref()?.boot_resub_done();
            let v1 = network.nodes[1].as_ref()?.boot_resub_done();
            (v0 && v1).then_some(())
        },
        time::Duration::from_secs(15),
        time::Duration::from_millis(100),
    )
    .await;

    assert!(
        observed.is_some(),
        "boot_resub_done did not flip on both validators within 15s. \
         v0={}, v1={}",
        network.nodes[0]
            .as_ref()
            .map(|n| n.boot_resub_done())
            .unwrap_or(false),
        network.nodes[1]
            .as_ref()
            .map(|n| n.boot_resub_done())
            .unwrap_or(false),
    );

    // Self-heal sweep should not have force-bounced anyone in steady state —
    // both peers should have completed the SUBSCRIBE round-trip cleanly via
    // the boot one-shot path. Non-zero here would mean the sweep mistook
    // healthy peers for the bug condition; that's a false-positive bug.
    for (i, node) in network.live_nodes().enumerate() {
        assert_eq!(
            node.direct_peer_force_bounce_count(),
            0,
            "validator {i} self-heal sweep bounced a peer in steady state — \
             expected 0 bounces. (False positive in the missing-CONTACT_INFO check?)",
        );
    }
}

/// Regression test: with `direct_peers` configured, restarting one validator
/// in a 4-validator network must not stall consensus — the surviving 3-of-4
/// supermajority must keep producing blocks, and the restarted validator
/// must rejoin and catch up. This mirrors `test_validator_crash_and_recovery`
/// but exercises the direct_peers-driven mesh self-heal code paths instead
/// of the bootstrap-only path.
#[tokio::test]
async fn test_direct_peers_restart_recovery() {
    let _slot = test_slot().await;
    let num_shards = 1;
    let mut network = TestNetwork::create(4, num_shards).await;
    network.enable_all_to_all_direct_peers();
    network.start_validators().await;

    network.register_and_wait_for_fid(1000).await.unwrap();
    let cast_before = network
        .send_and_wait_for_cast(1000, "before restart")
        .await
        .unwrap();

    network.wait_for_next_block_on_all_shards().await;
    let height_at_restart = network.max_block_height();

    // Stop validator 0. Surviving 3/4 must continue.
    network.stop_validator_node(0).await;

    // Confirm survivors keep advancing past the restart height. If the
    // direct_peers config somehow stalled them (e.g., the boot one-shot
    // ran multiple times, or the sweep bounced healthy survivors), this
    // would time out.
    network
        .wait_for_block_on_subset(
            &[1, 2, 3],
            height_at_restart + 2,
            tokio::time::Duration::from_secs(30),
        )
        .await
        .expect("survivors did not advance with direct_peers configured");

    // Bring 0 back. Same direct_peers config carries over via
    // direct_peers_per_node, so the boot one-shot fires again on first
    // direct-peer connect post-restart.
    network.restart_validator_node(0).await;

    // Restarted validator must observe its boot one-shot.
    let resub = wait_for(
        || network.nodes[0].as_ref()?.boot_resub_done().then_some(()),
        time::Duration::from_secs(20),
        time::Duration::from_millis(100),
    )
    .await;
    assert!(
        resub.is_some(),
        "restarted validator 0 did not observe its boot one-shot fire within 20s",
    );

    // Network must catch up the restarted validator.
    let target = network.max_block_height();
    network
        .wait_for_block_with_timeout(target, tokio::time::Duration::from_secs(60))
        .await
        .expect("restarted validator did not catch up");

    // Pre-restart cast must be visible everywhere including the restarted
    // validator after sync.
    network
        .wait_for_cast(1000, cast_before.hash.clone())
        .await
        .expect("restarted validator did not surface pre-restart cast");

    // No false-positive bounces from the self-heal sweep — the sweep should
    // not have mistakenly disconnected any direct peer during normal
    // operation. Non-zero here would mean we're churning healthy peers.
    for (i, node) in network.live_nodes().enumerate() {
        let bounces = node.direct_peer_force_bounce_count();
        assert_eq!(
            bounces, 0,
            "validator {i} self-heal sweep bounced {bounces} peer(s) — \
             expected 0 in a healthy direct_peers network",
        );
    }

    assert_blocks_match_across_validators(&network);
}

/// Reads the by-name ENS proof over gRPC, returning it only once every live
/// validator answers with the identical proof.
async fn ens_proof_via_grpc(network: &TestNetwork, name: &str) -> Option<proto::UserNameProof> {
    let mut agreed: Option<proto::UserNameProof> = None;
    for node in network.live_nodes() {
        let mut client = node.client().await;
        let proof = client
            .get_username_proof(proto::UsernameProofRequest {
                name: name.as_bytes().to_vec(),
            })
            .await
            .ok()?
            .into_inner();
        match &agreed {
            None => agreed = Some(proof),
            Some(existing) if *existing == proof => {}
            Some(_) => return None,
        }
    }
    agreed
}

/// Publishes `message` through the read node's mempool, which re-broadcasts it
/// over mempool gossip, until `committed` holds or 30s pass. Early publishes can
/// race gossipsub mesh formation, hence the resubmission.
async fn gossip_until<F, Fut>(network: &TestNetwork, message: &proto::Message, committed: F) -> bool
where
    F: Fn() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    let read_node = network.read_nodes.first().expect("read node started");
    let deadline = tokio::time::Instant::now() + tokio::time::Duration::from_secs(30);
    while tokio::time::Instant::now() < deadline {
        let _ = read_node.submit_message_via_mempool(message.clone()).await;
        if committed().await {
            return true;
        }
        tokio::time::sleep(tokio::time::Duration::from_millis(300)).await;
    }
    false
}

/// Publishes `forged` over gossip until every validator's L1 gate has rejected
/// it, then waits for a block on every shard so that a copy admitted by any
/// other path would have had a chance to merge before the caller checks.
async fn gossip_until_rejected_by_every_validator(network: &TestNetwork, forged: &proto::Message) {
    let baselines: Vec<u64> = network
        .live_nodes()
        .map(|node| node.l1_rejection_count())
        .collect();
    let rejected_everywhere = gossip_until(network, forged, || async {
        network
            .live_nodes()
            .zip(&baselines)
            .all(|(node, baseline)| node.l1_rejection_count() > *baseline)
    })
    .await;
    assert!(
        rejected_everywhere,
        "not every validator's L1 gate rejected the forged message"
    );
    network.wait_for_next_block_on_all_shards().await;
}

/// Adapted from the NS-97 disclosure PoC. A `UsernameProof` for an ENS name the
/// publisher does not own is rejected on gRPC submit, and must be rejected just
/// the same when published over mempool gossip, since consensus only checks the
/// name's format.
#[tokio::test]
async fn test_forged_ens_proof_via_gossip_is_rejected() {
    let _slot = test_slot().await;
    let num_shards = 2;
    let mut network = TestNetwork::create(3, num_shards).await;
    network.start_validators().await;

    // A stolen name replaces the victim's proof in one shard's by-name index,
    // so both fids must land on the same shard.
    let router = ShardRouter {};
    let victim_fid = 20260;
    let attacker_fid = (20261..20360)
        .find(|fid| router.route_fid(*fid, num_shards) == router.route_fid(victim_fid, num_shards))
        .expect("found an attacker fid on the victim's shard");

    // ENS resolves to a 20-byte address, so the victim's genuine proof only
    // passes the ownership check if their custody is an Ethereum address.
    let victim_custody = alloy_signer_local::PrivateKeySigner::random();
    network
        .register_fid_with_eth_custody(victim_fid, &victim_custody)
        .await;
    network.wait_for_fid(victim_fid).await.unwrap();
    network
        .register_and_wait_for_fid(attacker_fid)
        .await
        .unwrap();
    network.wait_for_next_block_on_all_shards().await;
    network.start_read_node().await;
    let target_height = network.max_block_height();
    assert!(
        network.read_wait_for_block(target_height).await.is_some(),
        "read node did not catch up to validators before submission"
    );

    let (victim_signer, victim_address) = network.test_fids.get(&victim_fid).unwrap().clone();
    let (attacker_signer, attacker_address) = network.test_fids.get(&attacker_fid).unwrap().clone();
    let name = "victim.eth";
    network
        .chain_state
        .set_ens_owner(name, victim_address.clone());
    let now = factory::time::farcaster_time();

    // Positive control: a genuine proof published the same way does merge, so
    // the gossip path is live and the L1 check admits what it should.
    let victim_proof = messages_factory::username_proof::create_username_proof(
        victim_fid,
        proto::UserNameType::UsernameTypeEnsL1,
        name.to_string(),
        victim_address.clone(),
        "legit-ens-proof-signature".to_string(),
        (now - 60) as u64,
        Some(&victim_signer),
    );
    let victim_committed = gossip_until(&network, &victim_proof, || async {
        ens_proof_via_grpc(&network, name).await.map(|p| p.fid) == Some(victim_fid)
    })
    .await;
    assert!(
        victim_committed,
        "victim's genuine ENS proof never committed"
    );

    // Newer than the victim's proof, so it would win last-writer-wins if merged.
    let forged_proof = messages_factory::username_proof::create_username_proof(
        attacker_fid,
        proto::UserNameType::UsernameTypeEnsL1,
        name.to_string(),
        attacker_address.clone(),
        "garbage-not-an-ens-signature".to_string(),
        now as u64,
        Some(&attacker_signer),
    );
    assert!(
        network
            .first_live_node()
            .submit_message_via_grpc(forged_proof.clone())
            .await
            .is_err(),
        "gRPC submit unexpectedly accepted the forged ENS proof"
    );

    gossip_until_rejected_by_every_validator(&network, &forged_proof).await;

    let proof = ens_proof_via_grpc(&network, name)
        .await
        .expect("validators disagree on the stored proof");
    assert_eq!(proof.fid, victim_fid, "forged ENS proof merged via gossip");
    assert_eq!(proof.owner, victim_address);
    assert_blocks_match_across_validators(&network);
}

fn contract_verification_add(
    fid: u64,
    address: &[u8],
    claim_signature: Vec<u8>,
    signer: &SigningKey,
) -> proto::Message {
    messages_factory::create_message_with_data(
        fid,
        MessageType::VerificationAddEthAddress,
        proto::message_data::Body::VerificationAddAddressBody(proto::VerificationAddAddressBody {
            address: address.to_vec(),
            claim_signature,
            block_hash: vec![0x11; 32],
            verification_type: 1,
            chain_id: 1,
            protocol: proto::Protocol::Ethereum as i32,
        }),
        None,
        Some(signer),
    )
}

/// Looks for the verification in shard 0 (where verifications route once
/// `VerificationsOnShardZero` is active) and in every data shard.
fn has_verification(node: &dyn Node, fid: u64, address: &[u8]) -> bool {
    let found = |store| {
        matches!(
            VerificationStore::get_verification_add(store, fid, address, None),
            Ok(Some(_))
        )
    };
    found(&node.block_stores().verification_store)
        || node
            .shard_stores()
            .values()
            .any(|stores| found(&stores.verification_store))
}

/// A `verification_type = 1` (ERC-1271 contract) verification add whose claim
/// signature the contract rejects must not merge via mempool gossip: consensus
/// accepts any contract signature and leaves the check to admission.
#[tokio::test]
async fn test_forged_contract_verification_via_gossip_is_rejected() {
    let _slot = test_slot().await;
    let num_shards = 2;
    let mut network = TestNetwork::create(3, num_shards).await;
    network.start_validators().await;

    let victim_fid = 20460;
    let attacker_fid = 20461;
    for fid in [victim_fid, attacker_fid] {
        network.register_fid_on_all_validators(fid).await;
        network.wait_for_fid(fid).await.unwrap();
        network.wait_for_fid_on_block_engine(fid).await.unwrap();
    }
    network.wait_for_next_block_on_all_shards().await;
    network.start_read_node().await;
    let target_height = network.max_block_height();
    assert!(
        network.read_wait_for_block(target_height).await.is_some(),
        "read node did not catch up to validators before submission"
    );

    let (victim_signer, _) = network.test_fids.get(&victim_fid).unwrap().clone();
    let (attacker_signer, _) = network.test_fids.get(&attacker_fid).unwrap().clone();
    let contract: Vec<u8> = (0..20).map(|_| rand::random::<u8>()).collect();
    let genuine_signature = vec![0xab; 65];
    network
        .chain_state
        .accept_contract_signature(contract.clone(), genuine_signature.clone());

    // Positive control: the contract accepts the victim's claim signature.
    let victim_verification =
        contract_verification_add(victim_fid, &contract, genuine_signature, &victim_signer);
    let victim_committed = gossip_until(&network, &victim_verification, || async {
        network
            .live_nodes()
            .all(|node| has_verification(node, victim_fid, &contract))
    })
    .await;
    assert!(
        victim_committed,
        "victim's genuine contract verification never committed"
    );

    let forged_verification =
        contract_verification_add(attacker_fid, &contract, vec![0xcd; 65], &attacker_signer);
    assert!(
        network
            .first_live_node()
            .submit_message_via_grpc(forged_verification.clone())
            .await
            .is_err(),
        "gRPC submit unexpectedly accepted the forged contract verification"
    );

    gossip_until_rejected_by_every_validator(&network, &forged_verification).await;

    for (i, node) in network.live_nodes().enumerate() {
        assert!(
            !has_verification(node, attacker_fid, &contract),
            "validator {i} merged the forged contract verification via gossip"
        );
    }
    assert_blocks_match_across_validators(&network);
}

/// A libp2p peer with no mempool, engine or consensus behind it. It publishes exactly what a
/// test hands it, as a misbehaving peer could.
struct RoguePeer {
    gossip_tx: mpsc::Sender<GossipEvent<SnapchainValidatorContext>>,
    handle: tokio::task::JoinHandle<()>,
}

impl RoguePeer {
    /// Dials every validator and read node in `network`, joining the mesh the way any read node
    /// can.
    async fn connect(network: &TestNetwork) -> Self {
        let port = get_available_port();
        let address = format!("/ip4/{HOST_FOR_TEST}/udp/{port}/quic-v1");
        let bootstrap = network
            .gossip_addresses
            .iter()
            .cloned()
            .chain(network.read_nodes.iter().map(|n| n.gossip_address.clone()))
            .collect::<Vec<_>>()
            .join(",");
        let statsd_client = StatsdClientWrapper::new(
            cadence::StatsdClient::builder("", cadence::NopMetricSink {}).build(),
            true,
        );
        let mut gossip = SnapchainGossip::create(
            Keypair::generate(),
            &snapchain::network::gossip::Config::new(address, bootstrap),
            None,
            true,
            FarcasterNetwork::Devnet,
            statsd_client,
        )
        .await
        .unwrap();
        let gossip_tx = gossip.tx.clone();
        let handle = tokio::spawn(async move { gossip.start().await });
        Self { gossip_tx, handle }
    }

    async fn publish_message(&self, message: proto::Message) {
        self.gossip_tx
            .send(GossipEvent::BroadcastMempoolMessage(
                MempoolMessage::UserMessage(message),
            ))
            .await
            .expect("rogue gossip channel closed");
    }

    async fn publish_decided_value(&self, value: proto::DecidedValue) {
        self.gossip_tx
            .send(GossipEvent::BroadcastDecidedValue(value))
            .await
            .expect("rogue gossip channel closed");
    }
}

impl Drop for RoguePeer {
    fn drop(&mut self) {
        self.handle.abort();
    }
}

/// Holds a devnet engine schedule for the life of the guard. The schedule is process-wide, so a
/// test that uses this must run its body under `ran_in_own_process`.
struct DevnetSchedule;

impl DevnetSchedule {
    /// V20 until `cutover` (Unix seconds), then V21 and V22 in the same instant, as on testnet.
    fn v20_until(cutover: u64) -> Self {
        assert!(in_own_process(), "the devnet schedule is process-wide");
        Self::set_cutover(cutover);
        DevnetSchedule
    }

    fn set_cutover(cutover: u64) {
        EngineVersion::set_devnet_schedule(Some(vec![
            VersionSchedule {
                active_at: 0,
                version: EngineVersion::V20,
            },
            VersionSchedule {
                active_at: cutover,
                version: EngineVersion::V21,
            },
            VersionSchedule {
                active_at: cutover,
                version: EngineVersion::V22,
            },
        ]));
    }
}

impl Drop for DevnetSchedule {
    fn drop(&mut self) {
        EngineVersion::set_devnet_schedule(None);
    }
}

/// Waits for every read node to reach the validators' current block and shard heights.
async fn read_nodes_catch_up(network: &TestNetwork) -> bool {
    if network
        .read_wait_for_block(network.max_block_height())
        .await
        .is_none()
    {
        return false;
    }
    for shard_id in 1..=network.num_shards {
        if network
            .read_wait_for_shard_chunk(shard_id, network.max_shard_height(shard_id))
            .await
            .is_none()
        {
            return false;
        }
    }
    true
}

/// Every block and shard chunk a read node holds must be byte-identical to validator 0's.
fn assert_read_nodes_match_validators(network: &TestNetwork) {
    let validator = network.first_live_node();
    for (r, read_node) in network.read_nodes.iter().enumerate() {
        let common_height = read_node.num_blocks().min(validator.num_blocks()) as u64;
        for height in 1..=common_height {
            let block = |node: &dyn Node| {
                node.block_stores()
                    .block_store
                    .get_block_by_height(height)
                    .unwrap()
                    .unwrap_or_else(|| panic!("missing block {height}"))
                    .hash
            };
            assert_eq!(
                block(read_node),
                block(validator),
                "read node {r} block {height} differs from validator 0"
            );
        }
        for shard_id in 1..=network.num_shards {
            let common_height = read_node
                .num_shard_chunks(shard_id)
                .min(validator.num_shard_chunks(shard_id)) as u64;
            for height in 1..=common_height {
                let chunk = |node: &dyn Node| {
                    node.shard_stores()[&shard_id]
                        .shard_store
                        .get_chunk_by_height(height)
                        .unwrap()
                        .unwrap_or_else(|| panic!("missing shard {shard_id} chunk {height}"))
                        .hash
                };
                assert_eq!(
                    chunk(read_node),
                    chunk(validator),
                    "read node {r} shard {shard_id} chunk {height} differs from validator 0"
                );
            }
        }
    }
}

/// Publishes `messages` from `rogue` followed by `control`, until `control` commits on every
/// validator or 30s pass. A committed control shows the rogue's gossip was reaching the
/// validators' mempools in that round.
async fn rogue_gossip_until_committed(
    network: &TestNetwork,
    rogue: &RoguePeer,
    messages: &[proto::Message],
    control: &proto::Message,
) -> bool {
    let fid = control.data.as_ref().unwrap().fid;
    let deadline = tokio::time::Instant::now() + tokio::time::Duration::from_secs(30);
    while tokio::time::Instant::now() < deadline {
        for message in messages {
            rogue.publish_message(message.clone()).await;
        }
        rogue.publish_message(control.clone()).await;
        if network
            .live_nodes()
            .all(|node| node.cast_added(fid, control.hash.clone()).is_some())
        {
            return true;
        }
        tokio::time::sleep(tokio::time::Duration::from_millis(300)).await;
    }
    false
}

/// The `chain` a stored cast was signed with, read from `data_bytes` when present since `data`
/// may predate the field.
fn cast_chain(message: &proto::Message) -> Option<proto::ChainCast> {
    use prost::Message as _;
    let data = match &message.data_bytes {
        Some(bytes) => proto::MessageData::decode(bytes.as_slice()).ok()?,
        None => message.data.clone()?,
    };
    match data.body? {
        proto::message_data::Body::CastAddBody(body) => body.chain,
        _ => None,
    }
}

/// Takes the network across the V21/V22 cutover the way testnet will: V20 until an instant, then
/// both together. Before it, non-Pro 10k casts and banners stay out of blocks however they
/// arrive, and an out-of-range `chain` is ignored as v0.14.3 ignores it, so a network mixing this
/// build with the deployed one agrees. After it, those casts and banners commit, a bad `chain` is
/// refused on every path, and the read node follows every block across the boundary.
#[tokio::test]
async fn test_pro_variants_and_chained_casts_activate_at_the_cutover() {
    let _slot = test_slot().await;
    if ran_in_own_process("test_pro_variants_and_chained_casts_activate_at_the_cutover").await {
        return;
    }
    let _schedule = DevnetSchedule::v20_until(u64::MAX);
    let num_shards = 2;
    let mut network = TestNetwork::create(4, num_shards).await;
    network.start_validators().await;

    let fid = 21000;
    network.register_and_wait_for_fid(fid).await.unwrap();
    network.wait_for_next_block_on_all_shards().await;
    network.start_read_node().await;
    assert!(
        read_nodes_catch_up(&network).await,
        "read node did not catch up before the cutover"
    );
    let rogue = RoguePeer::connect(&network).await;
    let (signer, _) = network.test_fids.get(&fid).unwrap().clone();

    let ten_k_cast = |tag: &str| {
        messages_factory::casts::create_cast_add_rich(
            fid,
            &format!("{tag} {}", "x".repeat(2000)),
            Some(proto::CastType::TenKCast),
            vec![],
            None,
            vec![],
            None,
            Some(&signer),
        )
    };
    let banner = |tag: &str| {
        messages_factory::user_data::create_user_data_add(
            fid,
            proto::UserDataType::Banner,
            &format!("https://example.com/{tag}.png"),
            None,
            Some(&signer),
        )
    };
    let chained = |index, count| {
        messages_factory::casts::create_cast_add_with_body_suffix(
            fid,
            1,
            Some(proto::ChainCast {
                root: None,
                index,
                count,
            }),
            &[],
            None,
            &signer,
        )
    };
    let control = |tag: &str| {
        messages_factory::casts::create_cast_add(
            fid,
            &format!("control {tag}"),
            None,
            Some(&signer),
        )
    };

    assert_eq!(
        EngineVersion::current(FarcasterNetwork::Devnet),
        EngineVersion::V20
    );
    for message in [ten_k_cast("rpc before"), banner("rpc-before")] {
        let err = network
            .first_live_node()
            .submit_message_via_grpc(message)
            .await
            .expect_err("gRPC accepted a Pro-only variant from a non-Pro fid before the cutover");
        assert!(
            err.message().contains("Pro subscription required"),
            "{err:?}"
        );
    }

    // Gossip admission lets any message claim Pro, so only block validation keeps these out.
    let gossiped_ten_k = ten_k_cast("gossip before");
    let gossiped_banner = banner("gossip-before");
    assert!(
        rogue_gossip_until_committed(
            &network,
            &rogue,
            &[gossiped_ten_k.clone(), gossiped_banner.clone()],
            &control("before"),
        )
        .await,
        "rogue gossip never reached the validators"
    );
    network.wait_for_next_block_on_all_shards().await;
    network.wait_for_next_block_on_all_shards().await;
    assert!(read_nodes_catch_up(&network).await);
    on_all_nodes(&network, |node, is_read, i| {
        assert!(
            node.cast_added(fid, gossiped_ten_k.hash.clone()).is_none(),
            "node (read={is_read}, idx={i}) committed a non-Pro 10k cast before the cutover"
        );
        assert!(
            node.user_data(fid, proto::UserDataType::Banner).is_none(),
            "node (read={is_read}, idx={i}) committed a non-Pro banner before the cutover"
        );
    });

    let ignored_chain = chained(3, 3);
    network
        .first_live_node()
        .submit_message_via_grpc(ignored_chain.clone())
        .await
        .expect("an out-of-range chain was refused before V22, unlike v0.14.3");
    assert!(network
        .wait_for_cast(fid, ignored_chain.hash.clone())
        .await
        .is_some());

    let cutover = FarcasterTime::current().to_unix_seconds() + 2;
    DevnetSchedule::set_cutover(cutover);
    while FarcasterTime::current().to_unix_seconds() <= cutover {
        tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;
    }
    network.wait_for_next_block_on_all_shards().await;
    assert_eq!(
        EngineVersion::current(FarcasterNetwork::Devnet),
        EngineVersion::V22
    );

    let ten_k_after = ten_k_cast("after");
    network
        .first_live_node()
        .submit_message_via_grpc(ten_k_after.clone())
        .await
        .expect("gRPC refused a non-Pro 10k cast after the cutover");
    assert!(network
        .wait_for_cast(fid, ten_k_after.hash.clone())
        .await
        .is_some());
    let banner_after = banner("after");
    network
        .first_live_node()
        .submit_message_via_grpc(banner_after.clone())
        .await
        .expect("gRPC refused a non-Pro banner after the cutover");
    assert!(network
        .wait_for_user_data_via_grpc(fid, proto::UserDataType::Banner, banner_after.hash.clone())
        .await
        .is_some());

    let rejected_chain = chained(5, 5);
    let err = network
        .first_live_node()
        .submit_message_via_grpc(rejected_chain.clone())
        .await
        .expect_err("gRPC accepted an out-of-range chain after V22");
    assert!(
        err.message().contains("chain index out of range"),
        "{err:?}"
    );
    assert!(
        rogue_gossip_until_committed(
            &network,
            &rogue,
            &[rejected_chain.clone()],
            &control("after"),
        )
        .await,
        "rogue gossip never reached the validators"
    );

    let chain_start = chained(0, 3);
    network
        .first_live_node()
        .submit_message_via_grpc(chain_start.clone())
        .await
        .expect("gRPC refused a valid chained cast after V22");
    assert!(network
        .wait_for_cast(fid, chain_start.hash.clone())
        .await
        .is_some());

    network.wait_for_next_block_on_all_shards().await;
    network.wait_for_next_block_on_all_shards().await;
    assert!(
        read_nodes_catch_up(&network).await,
        "read node fell behind across the cutover"
    );
    on_all_nodes(&network, |node, is_read, i| {
        let at = format!("node (read={is_read}, idx={i})");
        assert!(
            node.cast_added(fid, ten_k_after.hash.clone()).is_some(),
            "{at} is missing the 10k cast"
        );
        assert_eq!(
            node.user_data(fid, proto::UserDataType::Banner)
                .map(|m| m.hash),
            Some(banner_after.hash.clone()),
            "{at} has the wrong banner"
        );
        assert!(
            node.cast_added(fid, ignored_chain.hash.clone()).is_some(),
            "{at} lost the cast committed before V22"
        );
        assert!(
            node.cast_added(fid, rejected_chain.hash.clone()).is_none(),
            "{at} committed an out-of-range chain after V22"
        );
        assert_eq!(
            node.cast_added(fid, chain_start.hash.clone())
                .and_then(|m| cast_chain(&m)),
            Some(proto::ChainCast {
                root: None,
                index: 0,
                count: 3
            }),
            "{at} did not keep the chain"
        );
    });
    assert_blocks_match_across_validators(&network);
    assert_read_nodes_match_validators(&network);
    assert_eq!(network.read_nodes[0].exit_errors(), Vec::<String>::new());
}

/// A peer publishes malformed messages straight onto the mempool topic. Every validator must drop
/// them and keep its mempool task, consensus must keep committing, and the read node must keep
/// following.
#[tokio::test]
async fn test_malformed_mempool_gossip_does_not_stall_the_network() {
    let _slot = test_slot().await;
    let num_shards = 2;
    let mut network = TestNetwork::create(3, num_shards).await;
    network.start_validators().await;

    let fid = 21100;
    network.register_and_wait_for_fid(fid).await.unwrap();
    network.wait_for_next_block_on_all_shards().await;
    network.start_read_node().await;
    assert!(read_nodes_catch_up(&network).await);
    let rogue = RoguePeer::connect(&network).await;
    let (signer, _) = network.test_fids.get(&fid).unwrap().clone();
    let cast =
        |text: &str| messages_factory::casts::create_cast_add(fid, text, None, Some(&signer));

    let mut no_data = cast("no data");
    no_data.data = None;
    no_data.data_bytes = None;
    let mut short_hash = cast("short hash");
    short_hash.hash.truncate(19);
    let mut bad_signature = cast("bad signature");
    bad_signature.signature[0] ^= 0xff;
    let malformed = [no_data, short_hash.clone(), bad_signature.clone()];

    // The second round only commits if the first round's malformed messages left the mempools
    // working.
    for round in 0..2 {
        assert!(
            rogue_gossip_until_committed(
                &network,
                &rogue,
                &malformed,
                &cast(&format!("control {round}")),
            )
            .await,
            "control cast never committed in round {round}"
        );
    }

    // gRPC submit fails on a validator whose mempool task has stopped.
    let validators = network.live_nodes().count();
    for i in 0..validators {
        let after = cast(&format!("after malformed gossip {i}"));
        network
            .live_nodes()
            .nth(i)
            .unwrap()
            .submit_message_via_grpc(after.clone())
            .await
            .unwrap_or_else(|e| panic!("validator {i} refused a valid cast: {e:?}"));
        assert!(
            network
                .wait_for_cast(fid, after.hash.clone())
                .await
                .is_some(),
            "cast submitted to validator {i} never committed"
        );
    }

    network.wait_for_next_block_on_all_shards().await;
    assert!(
        read_nodes_catch_up(&network).await,
        "read node stopped following"
    );
    on_all_nodes(&network, |node, is_read, i| {
        for message in [&short_hash, &bad_signature] {
            assert!(
                node.cast_added(fid, message.hash.clone()).is_none(),
                "node (read={is_read}, idx={i}) committed a malformed cast"
            );
        }
    });
    assert_blocks_match_across_validators(&network);
    assert_read_nodes_match_validators(&network);
    assert_eq!(network.read_nodes[0].exit_errors(), Vec::<String>::new());
}

/// Decided values a peer could publish to read nodes, each malformed in a way the read node
/// once unwrapped. Each carries a distinct `hash` so a test can confirm it arrived.
fn malformed_decided_values(next_height: u64) -> Vec<proto::DecidedValue> {
    let height = |shard_index| {
        Some(proto::Height {
            shard_index,
            block_number: next_height,
        })
    };
    let commits = |height, value, signer: Vec<u8>| {
        Some(proto::Commits {
            height,
            round: 0,
            value,
            signatures: vec![proto::CommitSignature {
                signer,
                signature: vec![0; 64],
            }],
        })
    };
    let value = Some(proto::ShardHash {
        shard_index: 1,
        hash: vec![1; 32],
    });
    let chunk = |marker: u8, header_height, commits| proto::DecidedValue {
        value: Some(proto::decided_value::Value::Shard(proto::ShardChunk {
            header: Some(proto::ShardHeader {
                height: header_height,
                ..Default::default()
            }),
            hash: vec![marker; 32],
            transactions: vec![],
            commits,
        })),
    };
    let block = |marker: u8, header, commits| proto::DecidedValue {
        value: Some(proto::decided_value::Value::Block(proto::Block {
            header,
            hash: vec![marker; 32],
            commits,
            ..Default::default()
        })),
    };
    let block_header = Some(proto::BlockHeader {
        height: height(0),
        ..Default::default()
    });
    vec![
        proto::DecidedValue { value: None },
        block(0xa1, None, None),
        chunk(0xa2, None, None),
        chunk(0xa3, height(7), None),
        // A shard chunk where the block shard expects a block.
        chunk(0xa4, height(0), None),
        chunk(0xa5, height(1), None),
        chunk(0xa6, height(1), commits(None, value.clone(), vec![1; 32])),
        chunk(0xa7, height(1), commits(height(1), None, vec![1; 32])),
        chunk(
            0xa8,
            height(1),
            commits(height(1), value.clone(), vec![1, 2, 3]),
        ),
        block(0xa9, block_header, commits(height(0), value, vec![1, 2, 3])),
    ]
}

/// A peer publishes malformed decided values to a read node. The read node must drop them, raise
/// no exit error, and keep syncing the real chain.
#[tokio::test]
async fn test_malformed_decided_values_do_not_stall_the_read_node() {
    let _slot = test_slot().await;
    let num_shards = 2;
    let mut network = TestNetwork::create(3, num_shards).await;
    network.start_validators().await;
    network.register_and_wait_for_fid(21200).await.unwrap();
    network.wait_for_next_block_on_all_shards().await;
    network.start_read_node().await;
    assert!(read_nodes_catch_up(&network).await);
    network.read_nodes[0].subscribe_to_decided_values().await;
    let rogue = RoguePeer::connect(&network).await;

    let malformed = malformed_decided_values(network.max_shard_height(1) as u64 + 1);
    let markers: Vec<Vec<u8>> = malformed
        .iter()
        .filter_map(|v| match &v.value {
            Some(proto::decided_value::Value::Block(block)) => Some(block.hash.clone()),
            Some(proto::decided_value::Value::Shard(chunk)) => Some(chunk.hash.clone()),
            None => None,
        })
        .collect();
    let read_node = &network.read_nodes[0];
    let deadline = tokio::time::Instant::now() + tokio::time::Duration::from_secs(30);
    while !markers.iter().all(|m| read_node.received_decided_value(m)) {
        assert!(
            tokio::time::Instant::now() < deadline,
            "read node never received every malformed decided value"
        );
        for value in &malformed {
            rogue.publish_decided_value(value.clone()).await;
        }
        tokio::time::sleep(tokio::time::Duration::from_millis(300)).await;
    }

    network.wait_for_next_block_on_all_shards().await;
    assert!(
        read_nodes_catch_up(&network).await,
        "read node stopped syncing after malformed decided values"
    );
    assert_eq!(read_node.exit_errors(), Vec::<String>::new());
    assert_read_nodes_match_validators(&network);
}

/// Validators sync only from peers in their validator set. While a late-starting validator
/// catches up, a non-validator peer advertising a status ahead of the network must not be sent
/// any sync requests.
#[tokio::test]
async fn test_validators_do_not_sync_from_non_validators() {
    let _slot = test_slot().await;
    use informalsystems_malachitebft_network::{
        Event as NetworkEvent, PeerId as MalachitePeerId, PeerIdExt,
    };
    use informalsystems_malachitebft_sync::{RawMessage, Status};

    let mut network = TestNetwork::create(4, 1).await;
    for i in 0..3 {
        network.start_validator_node(i).await;
    }
    network.wait_for_shard_chunk(1, 10).await.unwrap();

    let keypair = Keypair::generate();
    let peer_id = libp2p::identity::PublicKey::from(keypair.public()).to_peer_id();
    let (system_tx, mut system_rx) = mpsc::channel::<SystemMessage>(1000);
    let mut gossip = SnapchainGossip::create(
        keypair,
        &snapchain::network::gossip::Config::new(
            format!("/ip4/{HOST_FOR_TEST}/udp/{}/quic-v1", get_available_port()),
            network.gossip_addresses.join(","),
        ),
        Some(system_tx),
        false,
        FarcasterNetwork::Devnet,
        StatsdClientWrapper::new(
            cadence::StatsdClient::builder("", cadence::NopMetricSink {}).build(),
            true,
        ),
    )
    .await
    .unwrap();
    let gossip_tx = gossip.tx.clone();
    let gossip_handle = tokio::spawn(async move { gossip.start().await });

    let status = Status::<SnapchainValidatorContext> {
        peer_id: MalachitePeerId::from_libp2p(&peer_id),
        height: Height::new(1, network.max_shard_height(1) as u64 + 1000),
        history_min_height: Height::new(1, 1),
    };
    network.start_validator_node(3).await;
    let deadline = tokio::time::Instant::now() + time::Duration::from_secs(10);
    let mut sync_requests = 0;
    let mut next_status = tokio::time::Instant::now();
    while tokio::time::Instant::now() < deadline {
        if tokio::time::Instant::now() >= next_status {
            let _ = gossip_tx
                .send(GossipEvent::BroadcastStatus(status.clone()))
                .await;
            next_status += time::Duration::from_millis(200);
        }
        if let Ok(Some(SystemMessage::MalachiteNetwork(
            _,
            NetworkEvent::Sync(RawMessage::Request { .. }),
        ))) = tokio::time::timeout(time::Duration::from_millis(50), system_rx.recv()).await
        {
            sync_requests += 1;
        }
    }
    gossip_handle.abort();

    assert_eq!(
        sync_requests, 0,
        "validators sent sync requests to a non-validator peer"
    );
    // The late validator still catches up from the other validators.
    network
        .wait_for_shard_chunk(1, network.max_shard_height(1))
        .await
        .expect("late validator did not catch up");
}
