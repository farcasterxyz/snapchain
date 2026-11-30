use crate::{
    connectors::{self},
    consensus,
    mempool::{self, block_receiver},
    network::{self, http_server},
    proto::FarcasterNetwork,
    storage,
};
use clap::Parser;
use figment::{
    providers::{Env, Format, Serialized, Toml},
    Figment,
};
use serde::{Deserialize, Serialize};
use std::error::Error;
use std::path::Path;
use std::time::Duration;

pub const DEFAULT_GOSSIP_PORT: u16 = 3382;
pub const DEFAULT_RPC_PORT: u16 = 3383;
pub const DEFAULT_HTTP_PORT: u16 = 3381;

#[derive(Debug, Deserialize, Serialize)]
pub struct StatsdConfig {
    pub prefix: String,
    pub addr: String,
    pub use_tags: bool,
}

impl Default for StatsdConfig {
    fn default() -> Self {
        Self {
            prefix: "".to_string(), //TODO: "snapchain" eventually
            addr: "127.0.0.1:8125".to_string(),
            use_tags: true,
        }
    }
}

#[derive(Debug, Deserialize, Serialize)]
pub struct PruningConfig {
    #[serde(
        with = "humantime_serde",
        skip_serializing_if = "Option::is_none",
        default // TODO: for now defaults to None, but should be 1mo.
    )]
    pub block_retention: Option<Duration>,
    #[serde(with = "humantime_serde")]
    pub event_retention: Duration,
    // 6-field cron syntax (sec min hour day month dow), e.g. "0 15 0 * * *"
    // for 00:15 UTC daily. When unset, defaults to "0 0 0 * * *" (00:00 UTC).
    // Operators can set a per-validator offset so that pruning is not
    // synchronized across the cluster.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub event_pruning_schedule: Option<String>,
}

impl Default for PruningConfig {
    fn default() -> Self {
        Self {
            block_retention: None,
            event_retention: Duration::from_secs(60 * 60 * 24 * 3), // 3 days
            event_pruning_schedule: None,
        }
    }
}

#[derive(Debug, Deserialize, Serialize)]
pub struct ReplicationConfig {
    pub enable: bool,

    // Note: you shouldn't set these values in the config file, they are
    // intended to be statically defined across the whole network.
    pub snapshot_interval: u64, // Specified in number of blocks

    #[serde(with = "humantime_serde")]
    pub snapshot_max_age: Duration,
}

impl Default for ReplicationConfig {
    fn default() -> Self {
        Self {
            enable: true,
            snapshot_interval: (60 * 60 * 8), // every ~8 hours (in number of blocks)
            snapshot_max_age: Duration::from_secs(60 * 60 * 24), // keep snapshots for 24 hours
        }
    }
}

#[derive(Debug, Deserialize, Serialize)]
pub struct Config {
    pub log_format: String,
    pub fnames: connectors::fname::Config,
    pub onchain_events: connectors::onchain_events::Config,
    pub base_onchain_events: connectors::onchain_events::Config,
    pub consensus: consensus::consensus::Config,
    pub gossip: network::gossip::Config,
    pub mempool: mempool::mempool::Config,
    pub l1_gate: mempool::l1_gate::Config,
    pub snapshot: storage::db::snapshot::Config,
    pub rpc_auth: String,
    pub admin_rpc_auth: String,
    pub rpc_address: String,
    pub http_address: String,
    pub rocksdb_dir: String,
    pub clear_db: bool,
    pub check_config: bool,
    pub statsd: StatsdConfig,
    pub l1_rpc_url: String,
    pub fc_network: FarcasterNetwork,
    pub read_node: bool,
    pub pruning: PruningConfig,
    pub http_server: http_server::Config,
    pub api_connections: network::api_listener::Config,
    pub mesh: network::mesh::config::Config,
    pub replication: ReplicationConfig,
    pub block_receiver: block_receiver::Config,
}

impl Default for Config {
    fn default() -> Self {
        Config {
            log_format: "text".to_string(),
            fnames: connectors::fname::Config::default(),
            onchain_events: connectors::onchain_events::Config::default(),
            base_onchain_events: connectors::onchain_events::Config::default(),
            consensus: consensus::consensus::Config::default(),
            gossip: network::gossip::Config::default(),
            mempool: mempool::mempool::Config::default(),
            l1_gate: mempool::l1_gate::Config::default(),
            rpc_auth: "".to_string(),
            admin_rpc_auth: "".to_string(),
            rpc_address: format!("0.0.0.0:{}", DEFAULT_RPC_PORT),
            http_address: format!("0.0.0.0:{}", DEFAULT_HTTP_PORT),
            rocksdb_dir: ".rocks".to_string(),
            clear_db: false,
            check_config: false,
            statsd: StatsdConfig::default(),
            l1_rpc_url: "".to_string(),
            fc_network: FarcasterNetwork::Devnet,
            snapshot: storage::db::snapshot::Config::default(),
            read_node: false,
            pruning: PruningConfig::default(),
            http_server: http_server::Config::default(),
            api_connections: network::api_listener::Config::default(),
            mesh: network::mesh::config::Config::default(),
            replication: ReplicationConfig::default(),
            block_receiver: block_receiver::Config::default(),
        }
    }
}

#[derive(Parser)]
pub struct CliArgs {
    #[arg(long, help = "Log format (text or json)")]
    log_format: Option<String>,

    #[arg(long, help = "Path to the config file")]
    config_path: String,

    #[arg(long, action, help = "Start the node with a clean database")]
    clear_db: bool,

    #[arg(
        long,
        action,
        help = "Load and validate the configuration, then exit without starting the node \
                (exit code 0 if valid, 1 if not)"
    )]
    check_config: bool,
    // All new arguments that are to override values from config files or environment variables
    // should be probably be optional (`Option<T>`) and without a default. Setting a default
    // in this case will have the effect of automatically overriding all previous configuration
    // layers. Remember to add the override code below and a test case.
}

pub fn load_and_merge_config(args: Vec<String>) -> Result<Config, Box<dyn Error>> {
    let cli_args = CliArgs::try_parse_from(args)?;

    let mut figment = Figment::from(Serialized::defaults(Config::default()));

    if Path::new(&cli_args.config_path).exists() {
        // Syntax-check the file ourselves before handing it to figment:
        // figment's TOML error echoes the offending source line, and this
        // file carries the consensus private key — a stray token on that line
        // must not put the key into captured stderr. Report position and
        // message only.
        let raw = std::fs::read_to_string(&cli_args.config_path)?;
        if let Err(e) = raw.parse::<toml::Table>() {
            let position = match e.span() {
                Some(span) => {
                    let line = raw[..span.start.min(raw.len())].matches('\n').count() + 1;
                    format!(" at line {}", line)
                }
                None => String::new(),
            };
            return Err(format!(
                "config file {}: TOML parse error{}: {}",
                &cli_args.config_path,
                position,
                e.message()
            )
            .into());
        }
        figment = figment.merge(Toml::file(&cli_args.config_path));
    } else {
        return Err(format!("config file not found: {}", &cli_args.config_path).into());
    }

    figment = figment.merge(Env::prefixed("SNAPCHAIN_").split("__"));

    let mut config: Config = figment.extract()?;

    if let Some(log_format) = cli_args.log_format {
        config.log_format = log_format;
    }
    config.clear_db = cli_args.clear_db;
    config.check_config = cli_args.check_config;

    Ok(config)
}
