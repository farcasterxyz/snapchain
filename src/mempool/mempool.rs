use governor::clock::QuantaClock;
use governor::state::{InMemoryState, NotKeyed};
use moka::policy::EvictionPolicy;
use serde::{Deserialize, Serialize};
use std::cmp::PartialEq;
use std::sync::Arc;
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    time::Duration,
};
use tokio::sync::{broadcast, mpsc, oneshot};
use tokio::time::Instant;

use crate::core::error::HubError;
use crate::core::util::FarcasterTime;
use crate::core::validations::{self, error::ValidationError};
use crate::mempool::routing;
use crate::proto::{
    Block, FarcasterNetwork, Height, MessageType, OnChainEventType, StoreType, Transaction,
};
use crate::storage::store::block_engine::BlockStores;
use crate::{
    core::types::SnapchainValidatorContext,
    network::gossip::GossipEvent,
    proto::{self, ShardChunk},
    storage::{
        db::RocksDbTransactionBatch,
        store::{
            account::{
                get_message_by_key, make_message_primary_key, make_ts_hash, type_to_set_postfix,
                verify_message_signer,
            },
            mempool_poller::MempoolMessage,
            stores::{Limits, Stores},
        },
        util::bytes_compare,
    },
    utils::statsd_wrapper::StatsdClientWrapper,
};

use super::routing::{MessageRouter, ShardRouter};
use crate::version::version::{EngineVersion, ProtocolFeature};
use governor::{Quota, RateLimiter};
use moka::sync::{Cache, CacheBuilder};
use std::num::NonZeroU32;
use tracing::{error, warn};

type DirectRateLimiter = RateLimiter<NotKeyed, InMemoryState, QuantaClock>;

pub struct RateLimitsConfig {
    pub time_to_idle: Duration,
    pub max_capacity: u64,
}

impl Default for RateLimitsConfig {
    fn default() -> Self {
        Self {
            time_to_idle: Duration::from_secs(60 * 2 * 2),
            // Make time to idle 2x the rate limit window so it's ok if out of sync
            max_capacity: 1_000_000,
        }
    }
}

pub struct RateLimits {
    shard_stores: HashMap<u32, Stores>,
    rate_limits_by_fid: Cache<u64, Arc<DirectRateLimiter>>,
    statsd_client: StatsdClientWrapper,
    message_router: Box<dyn MessageRouter>,
    num_shards: u32,
}

impl RateLimits {
    pub fn new(
        shard_stores: HashMap<u32, Stores>,
        config: RateLimitsConfig,
        statsd_client: StatsdClientWrapper,
        num_shards: u32,
    ) -> Self {
        RateLimits {
            shard_stores,
            statsd_client,
            rate_limits_by_fid: CacheBuilder::new(config.max_capacity)
                .time_to_idle(config.time_to_idle)
                .eviction_policy(EvictionPolicy::lru())
                .build(),
            message_router: Box::new(ShardRouter {}),
            num_shards,
        }
    }

    fn invalidate_rate_limiter_for_fid(&self, fid: u64) {
        self.rate_limits_by_fid.invalidate(&fid);
    }

    fn get_rate_limiter_for_fid(&self, fid: u64) -> Option<Arc<DirectRateLimiter>> {
        self.rate_limits_by_fid.optionally_get_with(fid, || {
            let shard_id = self.message_router.route_fid(fid, self.num_shards);
            let stores = self.shard_stores.get(&shard_id).unwrap();
            let storage_limits = stores.get_storage_limits(fid).unwrap();
            let storage_allowance: u32 = storage_limits
                .limits
                .iter()
                .map(|limits| limits.limit as u32)
                .sum();
            if storage_allowance == 0 {
                None
            } else {
                // If we update the quota, we should update [time_to_idle] accordingly
                Some(Arc::new(RateLimiter::direct(Quota::per_hour(
                    NonZeroU32::new(100.max(storage_allowance / 10)).unwrap(),
                ))))
            }
        })
    }

    /// Charges an RPC-submitted message against its fid's quota before the server simulates
    /// it, so a fid over its limit costs no simulation work. The signature and signer are
    /// checked first so a message can only spend the quota of the fid that signed it.
    pub fn charge_rpc_message(
        &self,
        message: &proto::Message,
        network: FarcasterNetwork,
    ) -> Result<(), HubError> {
        check_fids_fit_storage_keys(message)?;
        validate_gossiped_message(message, network)
            .map_err(|err| HubError::validation_failure(&err.to_string()))?;
        verify_signer_on_home_shard(
            self.message_router.as_ref(),
            self.num_shards,
            &self.shard_stores,
            message,
        )?;
        if charges_storage_quota(message) && !self.consume_for_fid(message.fid()) {
            return Err(HubError::rate_limited(&format!(
                "rate limit exceeded for FID {}",
                message.fid()
            )));
        }
        Ok(())
    }

    pub fn consume_for_fid(&self, fid: u64) -> bool {
        let rate_limiter = self.get_rate_limiter_for_fid(fid);
        self.statsd_client.gauge(
            "mempool.rate_limiter_entries",
            self.rate_limits_by_fid.entry_count(),
            vec![],
        );
        match rate_limiter {
            Some(rate_limiter) => rate_limiter.check().is_ok(),
            None => false,
        }
    }
}

// -------------------------------------------------------------------------------------------
// KEY_ADD rate limiter (NEYN-10579)
// -------------------------------------------------------------------------------------------
//
// Separate from the storage-quota-derived `RateLimits` above: this is a fixed, FIP-required
// safety guardrail at 1/min per FID for KEY_ADD messages specifically. `KEY_REMOVE` has its
// own limiter (`KeyRemoveRateLimits`) so revoking a key is never blocked by other traffic.
// Gating in the mempool covers both RPC-submitted and gossip-forwarded KEY_ADD messages: a
// rejection in `message_is_valid` both keeps the message out of the pool and suppresses
// downstream gossip (since `insert_into_shard` only gossips on the success branch).
//
// Always-on (not gated by `Config::enable_rate_limits`) because this is a safety guardrail,
// not a tunable throughput knob.
pub struct KeyAddRateLimits {
    rate_limits_by_fid: Cache<u64, Arc<DirectRateLimiter>>,
    statsd_client: StatsdClientWrapper,
}

impl KeyAddRateLimits {
    pub fn new(statsd_client: StatsdClientWrapper) -> Self {
        Self {
            rate_limits_by_fid: CacheBuilder::new(1_000_000)
                // 2× the 60s quota window: keeps idle entries around long enough to still block
                // a follow-up burst, and lets LRU reclaim entries that haven't sent a KEY_ADD
                // in a while without leaking memory per distinct FID observed.
                .time_to_idle(Duration::from_secs(120))
                .eviction_policy(EvictionPolicy::lru())
                .build(),
            statsd_client,
        }
    }

    /// Returns `true` if the caller is under-limit (may proceed), `false` if rate-limited.
    /// Mirrors the `RateLimits::consume_for_fid` shape so the caller sites remain symmetric.
    pub fn consume_for_fid(&self, fid: u64) -> bool {
        let limiter = self.rate_limits_by_fid.get_with(fid, || {
            // 1 KEY_ADD per minute per FID (FIP, NEYN-10579). The quota value is fixed — this
            // guardrail is not negotiable per-FID because a malicious or misbehaving client
            // could otherwise spray KEY_ADDs and force the merge path to do expensive crypto.
            Arc::new(RateLimiter::direct(Quota::per_minute(
                NonZeroU32::new(1).unwrap(),
            )))
        });
        self.statsd_client.gauge(
            "mempool.key_add_rate_limiter_entries",
            self.rate_limits_by_fid.entry_count(),
            vec![],
        );
        limiter.check().is_ok()
    }
}

/// KEY_REMOVE messages admitted per minute for each (fid, key, authorization type).
pub const KEY_REMOVE_RATE_LIMIT_PER_MINUTE: u32 = 5;

/// Most messages a single user message may cause to be pruned and still be admitted or
/// pulled into a proposal, until `BoundedPruneSweep` activates and the engine limits each
/// block's prune events itself. Each pruned message emits a HubEvent, so this keeps one
/// message's prune work small next to the rest of a block.
pub const MAX_PRUNE_SWEEP_PER_MESSAGE: u32 = 4096;

/// Most messages that the user messages in one proposal may cause to be pruned in total, until
/// `BoundedPruneSweep` activates and the engine applies the same budget per block. Keeps a
/// block's prune events small next to the rest of the block.
pub const MAX_PRUNE_SWEEP_PER_BLOCK: u32 = 4096;

/// Fixed limit on KEY_REMOVE, kept apart from the storage-quota limiter so a signer that spends
/// its fid's quota cannot stop the fid from revoking it.
///
/// Buckets are keyed by (fid, removed key, authorization type). Admission only accepts a
/// KEY_REMOVE that is authorized to remove its key, so a bucket can only be filled by messages
/// that would remove that same key, and a compromised key's self-revocations never touch the
/// custody bucket.
pub struct KeyRemoveRateLimits {
    rate_limits: Cache<(u64, Vec<u8>, u32), Arc<DirectRateLimiter>>,
    statsd_client: StatsdClientWrapper,
}

impl KeyRemoveRateLimits {
    pub fn new(statsd_client: StatsdClientWrapper) -> Self {
        Self {
            rate_limits: CacheBuilder::new(1_000_000)
                .time_to_idle(Duration::from_secs(120))
                .eviction_policy(EvictionPolicy::lru())
                .build(),
            statsd_client,
        }
    }

    /// Returns `true` if the message may proceed, `false` if its bucket is empty.
    pub fn consume(&self, fid: u64, body: &proto::KeyRemoveBody) -> bool {
        let limiter =
            self.rate_limits
                .get_with((fid, body.key.clone(), body.signature_type), || {
                    Arc::new(RateLimiter::direct(Quota::per_minute(
                        NonZeroU32::new(KEY_REMOVE_RATE_LIMIT_PER_MINUTE).unwrap(),
                    )))
                });
        self.statsd_client.gauge(
            "mempool.key_remove_rate_limiter_entries",
            self.rate_limits.entry_count(),
            vec![],
        );
        limiter.check().is_ok()
    }
}

// -------------------------------------------------------------------------------------------
// LIVE_AT rate limiter (FIP-268)
// -------------------------------------------------------------------------------------------
//
// LIVE_AT heartbeats have their own fixed budget so active users can publish frequent presence
// updates without consuming the normal per-FID storage-derived mempool budget.
pub struct LiveAtRateLimits {
    shard_stores: HashMap<u32, Stores>,
    rate_limits_by_fid: Cache<u64, Arc<DirectRateLimiter>>,
    statsd_client: StatsdClientWrapper,
    message_router: Box<dyn MessageRouter>,
    num_shards: u32,
}

impl LiveAtRateLimits {
    const RATE_LIMIT_PER_STORAGE_UNIT: u32 = 5000;

    pub fn new(
        shard_stores: HashMap<u32, Stores>,
        statsd_client: StatsdClientWrapper,
        num_shards: u32,
    ) -> Self {
        Self {
            shard_stores,
            rate_limits_by_fid: CacheBuilder::new(1_000_000)
                // 2× the 1h quota window: prevents idle eviction from refreshing an hourly
                // bucket early while still allowing LRU cleanup for inactive FIDs.
                .time_to_idle(Duration::from_secs(60 * 60 * 2))
                .eviction_policy(EvictionPolicy::lru())
                .build(),
            statsd_client,
            message_router: Box::new(ShardRouter {}),
            num_shards,
        }
    }

    pub fn consume_for_fid(&self, fid: u64) -> bool {
        let rate_limiter = self.rate_limits_by_fid.optionally_get_with(fid, || {
            let shard_id = self.message_router.route_fid(fid, self.num_shards);
            let stores = self.shard_stores.get(&shard_id).unwrap();
            let storage_limits = stores.get_storage_limits(fid).unwrap();
            if storage_limits.units == 0 {
                None
            } else {
                let quota = storage_limits
                    .units
                    .saturating_mul(Self::RATE_LIMIT_PER_STORAGE_UNIT);
                Some(Arc::new(RateLimiter::direct(Quota::per_hour(
                    NonZeroU32::new(quota).unwrap(),
                ))))
            }
        });
        self.statsd_client.gauge(
            "mempool.live_at_rate_limiter_entries",
            self.rate_limits_by_fid.entry_count(),
            vec![],
        );
        match rate_limiter {
            Some(rate_limiter) => rate_limiter.check().is_ok(),
            None => false,
        }
    }

    fn invalidate_rate_limiter_for_fid(&self, fid: u64) {
        self.rate_limits_by_fid.invalidate(&fid);
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Config {
    pub queue_size: u32,
    pub allow_unlimited_mempool_size: bool,
    pub capacity_per_shard: u64,
    pub rx_poll_interval: Duration,
    pub enable_rate_limits: bool,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            queue_size: 5000,
            allow_unlimited_mempool_size: false,
            capacity_per_shard: 1_000_000,
            rx_poll_interval: Duration::from_millis(1),
            enable_rate_limits: true,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub enum MempoolMessageKind {
    ValidatorMessage = 1,
    UserMessage = 2,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct MempoolKey {
    message_kind: MempoolMessageKind,
    timestamp: u64, // in unix seconds
    identity: String,
}

impl MempoolKey {
    pub fn new(message_kind: MempoolMessageKind, timestamp: u64, identity: String) -> Self {
        MempoolKey {
            message_kind,
            timestamp,
            identity,
        }
    }

    pub fn identity(self) -> String {
        self.identity
    }
}

// Extension traits for proto types that depend on mempool types
pub trait MessageMempoolExt {
    fn mempool_key(&self) -> MempoolKey;
}

impl MessageMempoolExt for proto::Message {
    fn mempool_key(&self) -> MempoolKey {
        // TODO: Consider revisiting choice of timestamp here as backdated messages currently are prioritized.
        let timestamp = self.data.as_ref().map_or(0, |data| {
            FarcasterTime::new(data.timestamp as u64).to_unix_seconds()
        });
        MempoolKey::new(MempoolMessageKind::UserMessage, timestamp, self.hex_hash())
    }
}

pub trait ValidatorMessageMempoolExt {
    fn mempool_key(&self) -> MempoolKey;
}

impl ValidatorMessageMempoolExt for proto::ValidatorMessage {
    fn mempool_key(&self) -> MempoolKey {
        if let Some(onchain_event) = &self.on_chain_event {
            MempoolKey::new(
                MempoolMessageKind::ValidatorMessage,
                onchain_event.block_timestamp,
                hex::encode(&onchain_event.transaction_hash) + &onchain_event.log_index.to_string(),
            )
        } else if let Some(fname_transfer) = &self.fname_transfer {
            MempoolKey::new(
                MempoolMessageKind::ValidatorMessage,
                fname_transfer.proof.as_ref().unwrap().timestamp,
                fname_transfer.id.to_string(),
            )
        } else if let Some(block_event) = &self.block_event {
            MempoolKey::new(
                MempoolMessageKind::ValidatorMessage,
                block_event.block_timestamp(),
                block_event.seqnum().to_string(),
            )
        } else {
            MempoolKey::new(
                MempoolMessageKind::ValidatorMessage,
                0,
                "unknown".to_string(),
            )
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MempoolSource {
    Gossip,
    RPC,
    Local,
}

#[derive(Debug)]
pub enum MempoolRequest {
    AddMessage(
        MempoolMessage,
        MempoolSource,
        Option<oneshot::Sender<Result<(), HubError>>>,
    ),
    GetSize(oneshot::Sender<HashMap<u32, u64>>),
}

impl MempoolMessage {
    pub fn mempool_key(&self) -> MempoolKey {
        match self {
            MempoolMessage::UserMessage(msg) => msg.mempool_key(),
            MempoolMessage::OnchainEvent(event)
            | MempoolMessage::OnchainEventForMigration(event) => {
                let validator_message = proto::ValidatorMessage {
                    on_chain_event: Some(event.clone()),
                    fname_transfer: None,
                    block_event: None,
                };
                validator_message.mempool_key()
            }
            MempoolMessage::FnameTransfer(fname) => {
                let validator_message = proto::ValidatorMessage {
                    on_chain_event: None,
                    fname_transfer: Some(fname.clone()),
                    block_event: None,
                };
                validator_message.mempool_key()
            }
            MempoolMessage::BlockEvent {
                for_shard: _,
                message: block_event,
            } => {
                let validator_message = proto::ValidatorMessage {
                    on_chain_event: None,
                    fname_transfer: None,
                    block_event: Some(block_event.clone()),
                };
                validator_message.mempool_key()
            }
        }
    }
}

pub struct MempoolMessagesRequest {
    pub shard_id: u32,
    pub message_tx: oneshot::Sender<Vec<MempoolMessage>>,
    pub max_messages_per_block: u32,
}

pub struct ReadNodeMempool {
    shard_stores: HashMap<u32, Stores>,
    block_stores: BlockStores,
    message_router: Box<dyn MessageRouter>,
    num_shards: u32,
    mempool_rx: mpsc::Receiver<MempoolRequest>,
    gossip_tx: mpsc::Sender<GossipEvent<SnapchainValidatorContext>>,
    statsd_client: StatsdClientWrapper,
    network: FarcasterNetwork,
}

impl ReadNodeMempool {
    pub fn new(
        mempool_rx: mpsc::Receiver<MempoolRequest>,
        num_shards: u32,
        shard_stores: HashMap<u32, Stores>,
        block_stores: BlockStores,
        gossip_tx: mpsc::Sender<GossipEvent<SnapchainValidatorContext>>,
        statsd_client: StatsdClientWrapper,
        network: FarcasterNetwork,
    ) -> Self {
        ReadNodeMempool {
            shard_stores,
            block_stores,
            num_shards,
            mempool_rx,
            message_router: Box::new(ShardRouter {}),
            gossip_tx,
            statsd_client,
            network,
        }
    }

    fn message_already_exists(&self, shard: u32, message: &MempoolMessage) -> bool {
        let fid = message.fid();

        let db = if shard == 0 {
            Some(&self.block_stores.db)
        } else {
            self.shard_stores.get(&shard).map(|stores| &stores.db)
        };

        // Default to false in the error paths
        match db {
            None => {
                error!("Error finding store for shard: {}", shard);
                false
            }
            Some(db) => match message {
                MempoolMessage::UserMessage(message) => match &message.data {
                    None => false,
                    Some(message_data) => {
                        let Ok(ts_hash) = make_ts_hash(message_data.timestamp, &message.hash)
                        else {
                            return false;
                        };
                        match type_to_set_postfix(message_data.r#type()) {
                            Err(_) => {
                                // We hit this for link compact messages and it's expected. Return [false] so the message isn't filtered out
                                false
                            }
                            Ok(set_postfix) => {
                                let primary_key = make_message_primary_key(
                                    fid,
                                    set_postfix as u8,
                                    Some(&ts_hash),
                                );
                                let existing_message = get_message_by_key(
                                    db,
                                    &mut RocksDbTransactionBatch::new(),
                                    &primary_key,
                                );
                                match existing_message {
                                    Ok(Some(_)) => true,
                                    Err(_) | Ok(None) => false,
                                }
                            }
                        }
                    }
                },
                MempoolMessage::OnchainEvent(_)
                | MempoolMessage::OnchainEventForMigration(_)
                | MempoolMessage::FnameTransfer(_)
                | MempoolMessage::BlockEvent { .. } => {
                    // Don't do duplicate checks for validator messages. They are infrequent, and engine can handle duplicates.
                    false
                }
            },
        }
    }

    async fn gossip_message(&self, message: MempoolMessage, source: MempoolSource) {
        match message {
            MempoolMessage::UserMessage(_) => {
                // Don't re-broadcast messages that were received from gossip, other nodes will already have them.
                if source != MempoolSource::Gossip {
                    let result = self
                        .gossip_tx
                        .send(GossipEvent::BroadcastMempoolMessage(message))
                        .await;

                    if let Err(e) = result {
                        warn!("Failed to gossip message {:?}", e);
                    }
                }
            }
            _ => {}
        }
    }

    fn route_mempool_message(&self, message: &MempoolMessage) -> Vec<u32> {
        let fid_shard = self
            .message_router
            .route_fid(message.fid(), self.num_shards);
        let version = EngineVersion::current(self.network);

        // Fname transfers are mirrored to both the sender and receiver shard.
        match message {
            MempoolMessage::FnameTransfer(_fname_transfer) => {
                // Send the username transfer to all other shards, transfers from a->b->c are
                // correctly tracked. Due to current limitations of the engine, if we transfer from
                // shard 1 to shard 2, and then transfer within shard 2, we will keep the transfer
                // around forever on shard 1. See test_fname_transfer for an example.
                if version.is_enabled(ProtocolFeature::UsernameShardRoutingFix) {
                    (1..self.num_shards + 1).collect()
                } else {
                    vec![fid_shard]
                }
            }
            MempoolMessage::OnchainEventForMigration(_) => {
                // TODO(aditi): Remove this codepath after migrating onchain events to shard 0
                vec![0]
            }
            MempoolMessage::OnchainEvent(_) => {
                // Onchain events need to get to shard 0 so that we can support other messages (lend storage) in shard 0.
                vec![0, fid_shard]
            }
            MempoolMessage::BlockEvent {
                for_shard,
                message: _,
            } => {
                vec![*for_shard]
            }
            MempoolMessage::UserMessage(message) => {
                vec![routing::route_message(
                    &self.message_router,
                    message,
                    self.num_shards,
                    version,
                )]
            }
        }
    }

    /// Checks the message's signer against the FID's home shard. Gossip comes from untrusted
    /// peers, so without this anyone could claim any FID with a throwaway key, filling the
    /// mempool and spending that FID's rate limits.
    fn verify_gossiped_signer(&self, message: &proto::Message) -> Result<(), HubError> {
        verify_signer_on_home_shard(
            self.message_router.as_ref(),
            self.num_shards,
            &self.shard_stores,
            message,
        )
    }

    /// The checks a read node runs on a gossiped user message before gossip relays it: the
    /// same stateless and signer checks validators run at admission.
    fn gossip_checks(
        &self,
        message: &MempoolMessage,
        source: &MempoolSource,
    ) -> Result<(), HubError> {
        let (MempoolMessage::UserMessage(user_message), MempoolSource::Gossip) = (message, source)
        else {
            return Ok(());
        };
        validate_gossiped_message(user_message, self.network)
            .map_err(|err| HubError::validation_failure(&err.to_string()))?;
        self.verify_gossiped_signer(user_message)
    }

    fn message_is_valid(&mut self, shard: u32, message: &MempoolMessage) -> Result<(), HubError> {
        if self.message_already_exists(shard, message) {
            return Err(HubError::duplicate("message has already been merged"));
        }
        Ok(())
    }

    pub async fn run(&mut self) {
        while let Some(message_request) = self.mempool_rx.recv().await {
            match message_request {
                MempoolRequest::AddMessage(message, source, reply_to) => {
                    self.statsd_client
                        .count("read_mempool.messages_received", 1, vec![]);
                    let result = self.gossip_checks(&message, &source).and_then(|()| {
                        let results: Vec<Result<(), HubError>> = self
                            .route_mempool_message(&message)
                            .iter()
                            .map(|shard| self.message_is_valid(*shard, &message))
                            .collect();
                        // If the message is valid on any shard then keep it. Else all shards return errors and just take the first error.
                        if results.iter().any(|res| res.is_ok()) {
                            Ok(())
                        } else {
                            results[0].clone()
                        }
                    });
                    if result.is_ok() {
                        self.gossip_message(message, source).await;
                        self.statsd_client
                            .count("read_mempool.messages_published", 1, vec![]);
                    }
                    if let Some(sender) = reply_to {
                        if let Err(_) = sender.send(result) {
                            error!("Unable to reply to add message request from mempool");
                        }
                    }
                }
                MempoolRequest::GetSize(reply_to) => {
                    // Read nodes don't have a local mempool, so the size is always 0
                    if let Err(_) = reply_to.send(HashMap::new()) {
                        error!("Unable to reply to message size request from mempool");
                    }
                }
            }
        }
        panic!("Mempool has exited");
    }
}

fn is_prunable(msg_type: MessageType) -> bool {
    matches!(
        msg_type,
        MessageType::CastAdd
            | MessageType::CastRemove
            | MessageType::LinkAdd
            | MessageType::LinkRemove
            | MessageType::LinkCompactState
            | MessageType::ReactionAdd
            | MessageType::ReactionRemove
            | MessageType::UserDataAdd
            | MessageType::VerificationAddEthAddress
            | MessageType::VerificationRemove
            | MessageType::UsernameProof
    )
}

/// The number of stored messages merging `message` would prune, judged from committed state.
fn estimated_prune_sweep(stores: &Stores, message: &proto::Message) -> u32 {
    let msg_type = message.msg_type();
    if !is_prunable(msg_type) {
        return 0;
    }
    stores
        .get_usage(message.fid(), msg_type, &mut RocksDbTransactionBatch::new())
        .map_or(0, |(count, max)| (count + 1).saturating_sub(max))
}

/// The number of messages merging `message` would prune, if that is more than
/// `MAX_PRUNE_SWEEP_PER_MESSAGE` and `version` does not yet bound sweeps per block.
pub(crate) fn prune_sweep_over_limit(
    stores: &Stores,
    message: &proto::Message,
    version: EngineVersion,
) -> Option<u32> {
    if version.is_enabled(ProtocolFeature::BoundedPruneSweep) {
        return None;
    }
    let sweep = estimated_prune_sweep(stores, message);
    (sweep > MAX_PRUNE_SWEEP_PER_MESSAGE).then_some(sweep)
}

/// One fid's usage of one store, counting messages already chosen for a proposal.
struct ProjectedStoreUsage {
    count: u32,
    max: u32,
    /// Prune work already charged to the proposal's budget for this store.
    charged: u32,
}

impl ProjectedStoreUsage {
    fn committed(stores: &Stores, fid: u64, msg_type: MessageType) -> Self {
        // Unreadable usage is treated as never over the limit, matching `estimated_prune_sweep`.
        let (count, max) = stores
            .get_usage(fid, msg_type, &mut RocksDbTransactionBatch::new())
            .unwrap_or((0, u32::MAX));
        Self {
            count,
            max,
            charged: 0,
        }
    }

    /// The prune work one more message adds to this store's sweep.
    fn added_sweep(&self) -> u32 {
        self.count
            .saturating_add(1)
            .saturating_sub(self.max)
            .saturating_sub(self.charged)
    }
}

/// Fids whose storage limit a storage lend in `messages` changes.
fn fids_with_storage_lends(messages: &[MempoolMessage]) -> HashSet<u64> {
    let mut fids = HashSet::new();
    for message in messages {
        let MempoolMessage::BlockEvent { message, .. } = message else {
            continue;
        };
        let Some(proto::block_event_data::Body::MergeMessageEventBody(body)) =
            message.data.as_ref().and_then(|data| data.body.as_ref())
        else {
            continue;
        };
        let Some(lend) = body.message.as_ref() else {
            continue;
        };
        if lend.msg_type() != MessageType::LendStorage {
            continue;
        }
        fids.insert(lend.fid());
        if let Some(proto::message_data::Body::LendStorageBody(lend_body)) =
            lend.data.as_ref().and_then(|data| data.body.as_ref())
        {
            fids.insert(lend_body.to_fid);
        }
    }
    fids
}

/// Splits messages pulled for one proposal into those to propose now and those to keep for a
/// later block, so their prune sweeps total at most `MAX_PRUNE_SWEEP_PER_BLOCK` until
/// `BoundedPruneSweep` activates. Estimates come from committed state, so prunable messages
/// from a fid whose storage a lend in the same proposal changes are also kept back: the lend
/// can raise their sweep past the estimate.
///
/// The engine merges all of a fid's messages before it sweeps, so each message is charged the
/// prune work it adds on top of the messages already chosen for the same fid and store.
pub(crate) fn defer_excess_prune_sweeps(
    stores: &Stores,
    messages: Vec<MempoolMessage>,
    version: EngineVersion,
) -> (Vec<MempoolMessage>, Vec<MempoolMessage>) {
    if version.is_enabled(ProtocolFeature::BoundedPruneSweep) {
        return (messages, vec![]);
    }
    let lent_fids = fids_with_storage_lends(&messages);
    let mut budget_left = MAX_PRUNE_SWEEP_PER_BLOCK;
    let mut projected: HashMap<(u64, StoreType), ProjectedStoreUsage> = HashMap::new();
    let mut proposed = Vec::with_capacity(messages.len());
    let mut deferred = vec![];
    for message in messages {
        if let MempoolMessage::UserMessage(user_msg) = &message {
            let msg_type = user_msg.msg_type();
            if is_prunable(msg_type) {
                let fid = user_msg.fid();
                if lent_fids.contains(&fid) {
                    deferred.push(message);
                    continue;
                }
                let usage = projected
                    .entry((fid, Limits::message_type_to_store_type(msg_type)))
                    .or_insert_with(|| ProjectedStoreUsage::committed(stores, fid, msg_type));
                let sweep = usage.added_sweep();
                if sweep > budget_left {
                    deferred.push(message);
                    continue;
                }
                budget_left -= sweep;
                usage.count += 1;
                usage.charged += sweep;
            }
        }
        proposed.push(message);
    }
    (proposed, deferred)
}

fn verify_signer_on_home_shard(
    message_router: &dyn MessageRouter,
    num_shards: u32,
    shard_stores: &HashMap<u32, Stores>,
    message: &proto::Message,
) -> Result<(), HubError> {
    let shard = message_router.route_fid(message.fid(), num_shards);
    let stores = shard_stores.get(&shard).ok_or_else(|| {
        HubError::invalid_internal_state(&format!("no stores for shard {}", shard))
    })?;
    verify_message_signer(
        &stores.onchain_event_store,
        &stores.db,
        &RocksDbTransactionBatch::new(),
        message,
    )
    .map_err(|err| HubError::validation_failure(&err.to_string()))
}

/// Whether `message` counts against its fid's storage-derived rate limit. LIVE_AT heartbeats
/// and KEY_REMOVE have their own limiters instead; KEY_REMOVE is kept off the quota so traffic
/// from a signer can't block that signer's revocation.
fn charges_storage_quota(message: &proto::Message) -> bool {
    !is_live_at(message) && key_remove_body(message).is_none()
}

/// Stateless checks for a user message received over gossip: data present and decodable,
/// hash, signature, network, size and body. Uses the wall clock and the current engine
/// version, since there is no block yet.
pub fn validate_gossiped_message(
    message: &proto::Message,
    network: FarcasterNetwork,
) -> Result<(), ValidationError> {
    // Consensus decides pro status. Claiming it here only relaxes limits, so admission never
    // refuses what consensus would accept.
    validations::message::validate_message(
        message,
        network,
        true,
        &FarcasterTime::current(),
        EngineVersion::current(network),
    )
}

/// RPC and gossip both rebuild `data` from the signed `data_bytes` before admission.
fn check_fids_fit_storage_keys(message: &proto::Message) -> Result<(), HubError> {
    message.data.as_ref().map_or(Ok(()), |data| {
        validations::validate_fids_fit_storage_keys(data)
            .map_err(|err| HubError::validation_failure(&err.to_string()))
    })
}

/// True iff the message body is a `KeyAddBody`. Defensive to missing `data` — a malformed
/// message without `data` cannot be a KEY_ADD and therefore shouldn't trip the KEY_ADD limiter;
/// it will fail later validation on its own.
fn key_remove_body(message: &proto::Message) -> Option<&proto::KeyRemoveBody> {
    match message.data.as_ref()?.body.as_ref()? {
        proto::message_data::Body::KeyRemoveBody(body) => Some(body),
        _ => None,
    }
}

fn is_key_add(message: &proto::Message) -> bool {
    match &message.data {
        Some(data) => matches!(data.body, Some(proto::message_data::Body::KeyAddBody(_))),
        None => false,
    }
}

fn is_live_at(message: &proto::Message) -> bool {
    match &message.data {
        Some(data) => matches!(
            data.body,
            Some(proto::message_data::Body::UserDataBody(ref body))
                if body.r#type == proto::UserDataType::LiveAt as i32
        ),
        None => false,
    }
}

fn live_at_lww_compare(existing: &proto::Message, incoming: &proto::Message) -> Option<i8> {
    let existing_data = existing.data.as_ref()?;
    let incoming_data = incoming.data.as_ref()?;
    let existing_ts_hash = make_ts_hash(existing_data.timestamp, &existing.hash).ok()?;
    let incoming_ts_hash = make_ts_hash(incoming_data.timestamp, &incoming.hash).ok()?;

    Some(bytes_compare(&existing_ts_hash, &incoming_ts_hash))
}

pub struct Mempool {
    config: Config,
    messages_request_rx: mpsc::Receiver<MempoolMessagesRequest>,
    messages: HashMap<u32, BTreeMap<MempoolKey, MempoolMessage>>,
    shard_decision_rx: broadcast::Receiver<ShardChunk>,
    block_decision_rx: broadcast::Receiver<Block>,
    statsd_client: StatsdClientWrapper,
    read_node_mempool: ReadNodeMempool,
    rate_limits: Option<Arc<RateLimits>>,
    // Set once the RPC server has taken the storage-quota limiter and charges RPC submissions
    // itself, so the mempool must not charge them a second time.
    storage_quota_charged_at_rpc: bool,
    // Always present (not `Option`) — KEY_ADD rate limiting is a FIP-required safety
    // guardrail, not a configurable throughput knob. See `KeyAddRateLimits`.
    key_add_rate_limits: KeyAddRateLimits,
    key_remove_rate_limits: KeyRemoveRateLimits,
    live_at_rate_limits: LiveAtRateLimits,
    live_at_messages_by_fid: HashMap<(u32, u64), MempoolKey>,
}

impl Mempool {
    pub fn new(
        config: Config,
        network: FarcasterNetwork,
        mempool_rx: mpsc::Receiver<MempoolRequest>,
        messages_request_rx: mpsc::Receiver<MempoolMessagesRequest>,
        num_shards: u32,
        shard_stores: HashMap<u32, Stores>,
        block_stores: BlockStores,
        gossip_tx: mpsc::Sender<GossipEvent<SnapchainValidatorContext>>,
        shard_decision_rx: broadcast::Receiver<ShardChunk>,
        block_decision_rx: broadcast::Receiver<Block>,
        statsd_client: StatsdClientWrapper,
    ) -> Self {
        Mempool {
            messages: HashMap::new(),
            messages_request_rx,
            shard_decision_rx,
            block_decision_rx,
            storage_quota_charged_at_rpc: false,
            rate_limits: if config.enable_rate_limits {
                Some(Arc::new(RateLimits::new(
                    shard_stores.clone(),
                    RateLimitsConfig::default(),
                    statsd_client.clone(),
                    num_shards,
                )))
            } else {
                None
            },
            key_add_rate_limits: KeyAddRateLimits::new(statsd_client.clone()),
            key_remove_rate_limits: KeyRemoveRateLimits::new(statsd_client.clone()),
            live_at_rate_limits: LiveAtRateLimits::new(
                shard_stores.clone(),
                statsd_client.clone(),
                num_shards,
            ),
            live_at_messages_by_fid: HashMap::new(),
            config,
            read_node_mempool: ReadNodeMempool::new(
                mempool_rx,
                num_shards,
                shard_stores,
                block_stores,
                gossip_tx,
                statsd_client.clone(),
                network,
            ),
            statsd_client,
        }
    }

    /// Hands the storage-quota limiter to the RPC server, which then charges RPC submissions
    /// before simulating them. From then on the mempool stops charging RPC-sourced messages
    /// against it so they aren't counted twice. Returns `None` when rate limits are disabled.
    pub fn rate_limits_for_rpc(&mut self) -> Option<Arc<RateLimits>> {
        let rate_limits = self.rate_limits.clone()?;
        self.storage_quota_charged_at_rpc = true;
        Some(rate_limits)
    }

    fn message_exceeds_rate_limits(
        &mut self,
        message: &MempoolMessage,
        source: &MempoolSource,
    ) -> bool {
        match message {
            MempoolMessage::UserMessage(user_msg) => {
                let fid = user_msg.fid();

                // KEY_REMOVE only counts against its own per-key limit, never the storage quota,
                // so a compromised signer cannot use up the quota to block its own revocation.
                if let Some(key_remove) = key_remove_body(user_msg) {
                    if !self.key_remove_rate_limits.consume(fid, key_remove) {
                        self.statsd_client
                            .count("mempool.key_remove_rate_limit_hit", 1, vec![]);
                        return true;
                    }
                    return false;
                }

                // KEY_ADD-specific 1/min limit (NEYN-10579). Gated in the mempool — not at RPC —
                // so both RPC-submitted and gossip-forwarded KEY_ADDs are dropped without
                // re-propagation when over limit. Non-key user messages fall through to the
                // storage-quota limiter below.
                // TODO(#10): this is also the hook for lazy `registration_tx_hash` replacement
                // eviction — wire in once the pending-FID flow lands.
                if is_key_add(user_msg) {
                    if !self.key_add_rate_limits.consume_for_fid(fid) {
                        self.statsd_client
                            .count("mempool.key_add_rate_limit_hit", 1, vec![]);
                        return true;
                    }
                }

                if is_live_at(user_msg) {
                    if !self.live_at_rate_limits.consume_for_fid(fid) {
                        self.statsd_client
                            .count("mempool.live_at_rate_limit_hit", 1, vec![]);
                        return true;
                    }
                }

                if !charges_storage_quota(user_msg)
                    || (*source == MempoolSource::RPC && self.storage_quota_charged_at_rpc)
                {
                    return false;
                }
                match &self.rate_limits {
                    Some(rate_limits) => !rate_limits.consume_for_fid(fid),
                    None => false,
                }
            }
            MempoolMessage::OnchainEvent(_)
            | MempoolMessage::OnchainEventForMigration(_)
            | MempoolMessage::FnameTransfer(_)
            | MempoolMessage::BlockEvent { .. } => false,
        }
    }

    fn message_already_exists(&mut self, shard: u32, message: &MempoolMessage) -> bool {
        self.read_node_mempool
            .message_already_exists(shard, message)
    }

    async fn pull_messages(&mut self, request: MempoolMessagesRequest) {
        let version = EngineVersion::current(self.read_node_mempool.network);
        let messages =
            self.take_messages(request.shard_id, request.max_messages_per_block, version);
        if let Err(_) = request.message_tx.send(messages) {
            error!("Unable to send message from mempool");
        }
    }

    /// Removes and returns the messages for one proposal on `shard_id`. Messages kept back by
    /// `defer_excess_prune_sweeps` go back into the mempool for a later proposal.
    pub(crate) fn take_messages(
        &mut self,
        shard_id: u32,
        max_messages_per_block: u32,
        version: EngineVersion,
    ) -> Vec<MempoolMessage> {
        let mut messages = vec![];
        while messages.len() < max_messages_per_block as usize {
            let shard_messages = self.messages.get_mut(&shard_id);
            match shard_messages {
                None => break,
                Some(shard_messages) => {
                    match shard_messages.pop_first() {
                        None => break,
                        Some((key, next_message)) => {
                            self.remove_live_at_index_for_message(shard_id, &key, &next_message);
                            // `at_admission = false`: keeps the feature-gate, BlockEvent-shard,
                            // and post-merge duplicate checks but skips the token-consuming
                            // rate limiter. The token was already consumed at insertion; a
                            // second check would always fail and permanently drop the message.
                            let result = self.message_is_valid(shard_id, &next_message, false);
                            if result.is_ok() {
                                messages.push(next_message);
                            }
                        }
                    };
                }
            }
        }

        let Some(stores) = self.read_node_mempool.shard_stores.get(&shard_id) else {
            return messages;
        };
        let (proposed, deferred) = defer_excess_prune_sweeps(stores, messages, version);
        if !deferred.is_empty() {
            self.statsd_client.count_with_shard(
                shard_id,
                "mempool.prune_sweep_deferred",
                deferred.len() as u64,
                vec![],
            );
        }
        for message in deferred {
            self.index_live_at_insert(shard_id, &message);
            self.messages
                .entry(shard_id)
                .or_default()
                .insert(message.mempool_key(), message);
        }
        proposed
    }

    pub fn message_is_valid(
        &mut self,
        shard: u32,
        message: &MempoolMessage,
        at_admission: bool,
    ) -> Result<(), HubError> {
        self.message_is_valid_from(
            shard,
            message,
            at_admission.then_some(&MempoolSource::Local),
        )
    }

    /// `admission_source` is `None` at pull time, which skips the token-consuming rate limits.
    fn message_is_valid_from(
        &mut self,
        shard: u32,
        message: &MempoolMessage,
        admission_source: Option<&MempoolSource>,
    ) -> Result<(), HubError> {
        // Not versioned: this only decides what this node pools and proposes.
        if let MempoolMessage::UserMessage(user_msg) = message {
            check_fids_fit_storage_keys(user_msg)?;
        }

        // Pre-feature admission gate for KEY_ADD / KEY_REMOVE. Provisional until
        // NEYN-10619 consolidates feature-gating into a single validate_user_message
        // hook at mempool admission.
        if let MempoolMessage::UserMessage(user_msg) = message {
            let msg_type = user_msg.msg_type();
            if matches!(
                msg_type,
                MessageType::ChannelUpdate
                    | MessageType::ChannelMember
                    | MessageType::ChannelPin
                    | MessageType::ChannelModerate
            ) {
                let version = EngineVersion::current(self.read_node_mempool.network);
                if !version.is_enabled(ProtocolFeature::ChannelMessages) {
                    return Err(HubError::validation_failure(
                        "channel messages not yet active",
                    ));
                }
            }
            if matches!(msg_type, MessageType::KeyAdd | MessageType::KeyRemove) {
                let version = EngineVersion::current(self.read_node_mempool.network);
                if !version.is_enabled(ProtocolFeature::GaslessSigners) {
                    return Err(HubError::validation_failure(
                        "gasless signers not yet active",
                    ));
                }
            }
        }

        // Check for block events that have already been merged
        if let MempoolMessage::BlockEvent { message, for_shard } = message {
            if *for_shard == 0 {
                return Err(HubError::invalid_internal_state(
                    "block event cannot be submitted to shard 0",
                ));
            }
            let stores = self.read_node_mempool.shard_stores.get(&for_shard).unwrap();
            if let Ok(max_seqnum) = stores.block_event_store.max_seqnum() {
                if message.seqnum() <= max_seqnum {
                    return Err(HubError::duplicate("block event has already been merged"));
                }
            }
        }

        if self.message_already_exists(shard, message) {
            return Err(HubError::duplicate("message has already been merged"));
        }
        if let MempoolMessage::UserMessage(user_msg) = message {
            let sweep = self
                .read_node_mempool
                .shard_stores
                .get(&shard)
                .and_then(|stores| {
                    prune_sweep_over_limit(
                        stores,
                        user_msg,
                        EngineVersion::current(self.read_node_mempool.network),
                    )
                });
            if let Some(sweep) = sweep {
                self.statsd_client.count_with_shard(
                    shard,
                    "mempool.prune_sweep_over_limit",
                    1,
                    vec![],
                );
                return Err(HubError::validation_failure(&format!(
                    "message would prune {} messages over the fid's storage limit; at most {} \
                     can be pruned by one message",
                    sweep, MAX_PRUNE_SWEEP_PER_MESSAGE
                )));
            }
        }
        // Rate-limit checks are token-consuming (the KEY_ADD limiter uses
        // `governor::RateLimiter::check`, which decrements the bucket). They must run
        // exactly once, at admission. Re-running them at pull time would double-charge
        // the 1/min KEY_ADD quota and silently drop every accepted message before it
        // ever reached the engine.
        let exceeds_rate_limits = match admission_source {
            Some(source) => self.message_exceeds_rate_limits(message, source),
            None => false,
        };
        if exceeds_rate_limits {
            self.statsd_client
                .count_with_shard(shard, "mempool.rate_limit_hit", 1, vec![]);
            return Err(HubError::rate_limited(&format!(
                "rate limit exceeded for FID {}",
                message.fid()
            )));
        }
        Ok(())
    }

    fn remove_live_at_index_for_message(
        &mut self,
        shard_id: u32,
        key: &MempoolKey,
        message: &MempoolMessage,
    ) {
        if let MempoolMessage::UserMessage(user_msg) = message {
            if is_live_at(user_msg) {
                let index_key = (shard_id, user_msg.fid());
                if self
                    .live_at_messages_by_fid
                    .get(&index_key)
                    .is_some_and(|indexed_key| indexed_key == key)
                {
                    self.live_at_messages_by_fid.remove(&index_key);
                }
            }
        }
    }

    fn prepare_live_at_insert(
        &mut self,
        shard_id: u32,
        message: &MempoolMessage,
    ) -> Result<Option<MempoolKey>, HubError> {
        let MempoolMessage::UserMessage(user_msg) = message else {
            return Ok(None);
        };
        if !is_live_at(user_msg) {
            return Ok(None);
        }

        let index_key = (shard_id, user_msg.fid());
        let Some(existing_key) = self.live_at_messages_by_fid.get(&index_key).cloned() else {
            return Ok(None);
        };
        let Some(existing_message) = self
            .messages
            .get(&shard_id)
            .and_then(|shard_messages| shard_messages.get(&existing_key))
            .cloned()
        else {
            self.live_at_messages_by_fid.remove(&index_key);
            return Ok(None);
        };

        let MempoolMessage::UserMessage(existing_user_msg) = &existing_message else {
            self.live_at_messages_by_fid.remove(&index_key);
            return Ok(None);
        };

        if live_at_lww_compare(existing_user_msg, user_msg).unwrap_or(1) > 0 {
            return Err(HubError::duplicate(
                "superseded by newer live_at in mempool",
            ));
        }

        Ok(Some(existing_key))
    }

    fn index_live_at_insert(&mut self, shard_id: u32, message: &MempoolMessage) {
        let MempoolMessage::UserMessage(user_msg) = message else {
            return;
        };
        if is_live_at(user_msg) {
            self.live_at_messages_by_fid
                .insert((shard_id, user_msg.fid()), user_msg.mempool_key());
        }
    }

    pub(crate) async fn insert(
        &mut self,
        message: MempoolMessage,
        source: MempoolSource,
    ) -> Result<(), HubError> {
        // RPC submissions are fully simulated before they get here; gossip from any peer is not.
        if let (MempoolMessage::UserMessage(user_message), MempoolSource::Gossip) =
            (&message, &source)
        {
            if let Err(err) =
                validate_gossiped_message(user_message, self.read_node_mempool.network)
            {
                self.statsd_client
                    .count("mempool.gossip_validation_failure", 1, vec![]);
                return Err(HubError::validation_failure(&err.to_string()));
            }
            if let Err(err) = self.read_node_mempool.verify_gossiped_signer(user_message) {
                self.statsd_client
                    .count("mempool.gossip_signer_rejected", 1, vec![]);
                return Err(err);
            }
        }

        let shard_ids = self.read_node_mempool.route_mempool_message(&message);

        let mut errors = vec![];
        for shard_id in shard_ids {
            if let Err(err) = self
                .insert_into_shard(shard_id, message.clone(), source.clone())
                .await
            {
                error!(
                    shard_id = shard_id.to_string(),
                    "Unable to insert message into mempool for shard: {}",
                    err.to_string()
                );
                errors.push(err)
            }
        }

        if !errors.is_empty() {
            // Just pick the first error because we need to return some error
            return Err(errors[0].clone());
        }

        Ok(())
    }

    async fn insert_into_shard(
        &mut self,
        shard_id: u32,
        message: MempoolMessage,
        source: MempoolSource,
    ) -> Result<(), HubError> {
        match self.messages.get_mut(&shard_id) {
            Some(shard_messages) => {
                if shard_messages.contains_key(&message.mempool_key()) {
                    // Exit early if the message already exists in the mempool
                    return Err(HubError::duplicate("message already in the mempool"));
                }
            }
            None => {}
        }

        let live_at_to_replace = self.prepare_live_at_insert(shard_id, &message)?;

        // Validator messages (onchain events, fname transfers, block events) are exempt so that
        // a pool full of user messages can't hold up storage rent or signer changes. A LIVE_AT
        // that replaces the fid's pending one doesn't grow the shard, so it is exempt too.
        if let (MempoolMessage::UserMessage(_), None) = (&message, &live_at_to_replace) {
            let shard_size = self
                .messages
                .get(&shard_id)
                .map_or(0, |messages| messages.len() as u64);
            if !self.config.allow_unlimited_mempool_size
                && shard_size >= self.config.capacity_per_shard
            {
                self.statsd_client.count_with_shard(
                    shard_id,
                    "mempool.capacity_limited",
                    1,
                    vec![],
                );
                return Err(HubError::unavailable("mempool is full for this shard"));
            }
        }

        // TODO(topocount): Maybe we don't need to run validations here? Related: rate-limit
        // checks (the only token-consuming part of `message_is_valid`) should ideally be
        // pulled out of `message_is_valid` entirely and run once, inline at this admission
        // entry point. That would let `pull_messages` drop the `at_admission` flag and call
        // a pure idempotent `message_is_valid` with no risk of accidentally re-charging the
        // limiter. The flag exists today as the minimal-surgery fix; the cleaner split is
        // deferred until the surrounding admission validations are reworked.
        let result = self.message_is_valid_from(shard_id, &message, Some(&source));
        if result.is_ok() {
            if let Some(old_key) = live_at_to_replace {
                if let Some(shard_messages) = self.messages.get_mut(&shard_id) {
                    shard_messages.remove(&old_key);
                }
            }
            match self.messages.get_mut(&shard_id) {
                None => {
                    let mut messages = BTreeMap::new();
                    messages.insert(message.mempool_key(), message.clone());
                    self.messages.insert(shard_id, messages);
                    self.statsd_client
                        .gauge_with_shard(shard_id, "mempool.size", 1);
                }
                Some(messages) => {
                    messages.insert(message.mempool_key(), message.clone());
                    self.statsd_client.gauge_with_shard(
                        shard_id,
                        "mempool.size",
                        messages.len() as u64,
                    );
                }
            }
            self.index_live_at_insert(shard_id, &message);

            self.statsd_client
                .count_with_shard(shard_id, "mempool.insert.success", 1, vec![]);

            self.read_node_mempool.gossip_message(message, source).await;
        } else {
            self.statsd_client
                .count("mempool.insert.failure", 1, vec![]);
        }

        result
    }

    fn remove_committed_txns(&mut self, height: Height, transactions: &Vec<Transaction>) {
        if let Some(mempool) = self.messages.get_mut(&height.shard_index) {
            for transaction in transactions {
                for user_message in &transaction.user_messages {
                    let key = user_message.mempool_key();
                    mempool.remove(&key);
                    if let Some(data) = &user_message.data {
                        if let Some(proto::message_data::Body::LendStorageBody(lend_storage)) =
                            &data.body
                        {
                            self.live_at_rate_limits
                                .invalidate_rate_limiter_for_fid(data.fid);
                            self.live_at_rate_limits
                                .invalidate_rate_limiter_for_fid(lend_storage.to_fid);
                            if let Some(rate_limits) = &self.rate_limits {
                                rate_limits.invalidate_rate_limiter_for_fid(data.fid);
                                rate_limits.invalidate_rate_limiter_for_fid(lend_storage.to_fid);
                            }
                        }
                    }
                    if is_live_at(user_message) {
                        let index_key = (height.shard_index, user_message.fid());
                        if self
                            .live_at_messages_by_fid
                            .get(&index_key)
                            .is_some_and(|indexed_key| indexed_key == &key)
                        {
                            self.live_at_messages_by_fid.remove(&index_key);
                        }
                    }
                    self.statsd_client.count_with_shard(
                        height.shard_index,
                        "mempool.remove.success",
                        1,
                        vec![],
                    );
                }
                for system_message in &transaction.system_messages {
                    mempool.remove(&system_message.mempool_key());
                    if let Some(onchain_event) = &system_message.on_chain_event {
                        if onchain_event.r#type() == OnChainEventType::EventTypeStorageRent {
                            // If the user buys more storage, we should bump their rate limit
                            if let Some(rate_limits) = &self.rate_limits {
                                rate_limits.invalidate_rate_limiter_for_fid(onchain_event.fid);
                            }
                            self.live_at_rate_limits
                                .invalidate_rate_limiter_for_fid(onchain_event.fid);
                        }
                    }
                    self.statsd_client.count_with_shard(
                        height.shard_index,
                        "mempool.remove.success",
                        1,
                        vec![],
                    );
                }
            }
        }
    }

    pub async fn run(&mut self) {
        let mut poll_interval = tokio::time::interval(self.config.rx_poll_interval);
        let mut last_inbound_message_poll_time = Instant::now();
        loop {
            tokio::select! {
                biased;

                message_request = self.messages_request_rx.recv() => {
                    if let Some(messages_request) = message_request {
                        self.pull_messages(messages_request).await
                    }
                }
                block = self.block_decision_rx.recv() => {
                    match block  {
                        Ok(block) => {
                            let header = block.header.expect("Expects block to have a header");
                            let height = header.height.expect("Expects header to have a height");
                            self.remove_committed_txns(height, &block.transactions)

                        }
                        Err(broadcast::error::RecvError::Closed) => {
                            panic!("Block decision tx is closed.");
                        },
                        Err(broadcast::error::RecvError::Lagged(count)) => {
                            error!(lag = count, "Block decision rx is lagged");
                        }
                    }
                }
                chunk = self.shard_decision_rx.recv() => {
                    match chunk {
                        Ok(chunk) => {
                            let header = chunk.header.expect("Expects chunk to have a header");
                            let height = header.height.expect("Expects header to have a height");
                            self.remove_committed_txns(height, &chunk.transactions)
                        },
                        Err(broadcast::error::RecvError::Closed) => {
                            panic!("Shard decision tx is closed.");
                        },
                        Err(broadcast::error::RecvError::Lagged(count)) => {
                            error!(lag = count, "Shard decision rx is lagged");
                        }
                    }
                }
                _ = poll_interval.tick() => {
                    let now = Instant::now();
                    self.statsd_client.gauge("mempool.queue_size", self.read_node_mempool.mempool_rx.len() as u64, vec![]);
                    self.statsd_client.time("mempool.inbound_message_poll_interval_ms", now.duration_since(last_inbound_message_poll_time).as_millis() as u64);
                    last_inbound_message_poll_time = now;
                    // We want to pull in multiple messages per poll so that throughput is not blocked on the polling frequency. The number of messages we pull should be fixed and relatively small so that the mempool isn't always stuck here.
                    let total_messages: u64 = self.messages.values().map(|m| m.len() as u64).sum();
                    self.statsd_client.gauge("mempool.total_messages", total_messages, vec![]);
                    for _ in 0..256 {
                        match self.read_node_mempool.mempool_rx.try_recv() {
                            Ok(MempoolRequest::AddMessage(message, source, reply_to)) => {
                                let result = self.insert(message, source).await;
                                if let Some(sender) = reply_to {
                                    if let Err(_) = sender.send(result) {
                                        error!("Unable to reply to add message request from mempool");
                                    }
                                }
                            }
                            Ok(MempoolRequest::GetSize(reply_to)) => {
                                let mut sizes = HashMap::new();
                                for (shard_id, messages) in &self.messages {
                                    sizes.insert(*shard_id, messages.len() as u64);
                                }
                                if let Err(_) = reply_to.send(sizes) {
                                    error!("Unable to reply to message size request from mempool");
                                }
                            }
                            Err(mpsc::error::TryRecvError::Disconnected) => {
                                panic!("Mempool tx is disconnected")
                            }
                            Err(mpsc::error::TryRecvError::Empty) => {
                                break;
                            },

                        }
                    }
                }
            }
        }
    }
}
