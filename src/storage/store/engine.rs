use super::account::{
    fold_channel_register_replica, get_channel_keys_by_owner_address, IntoU8,
    OnchainEventStorageError, UserDataStore, UsernameProofStore,
};
use crate::connectors::onchain_events;
use crate::consensus::proposer::ProposalSource;
use crate::core::{
    error::HubError,
    message::HubEventExt,
    types::Height,
    util::{expected_transactions_root, shard_transactions_hash, FarcasterTime},
    validations,
    validations::verification,
};
use crate::mempool::mempool::MempoolMessagesRequest;
use crate::proto::message_data::Body;
use crate::proto::shard_trie_entry_with_message::TrieMessage;
use crate::proto::BlockEvent;
use crate::proto::{
    self, hub_event, FarcasterNetwork, HubEvent, HubEventType, MessageType, OnChainEvent,
    OnChainEventType, Protocol, ShardChunk, ShardTrieEntryWithMessage, Transaction, UserDataType,
    UserNameProof,
};
use crate::storage::db::{PageOptions, RocksDB, RocksDbTransactionBatch};
use crate::storage::store::account::{
    drop_unknown_data_fields, BlockEventStorageError, CastStore, ChannelMemberStore,
    ChannelModerateStore, ChannelPinStore, ChannelUpdateStore, DerivedIndexGate, MergeContext,
    MessagesPage, StorageLendStore, StoreOptions, SweepLimit, VerificationStore,
};
use crate::storage::store::engine_metrics::Metrics;
use crate::storage::store::mempool_poller::{MempoolMessage, MempoolPoller, MempoolPollerError};
use crate::storage::store::migrations::{MigrationContext, MigrationRunner};
use crate::storage::store::stores::{StoreLimits, Stores};
use crate::storage::trie::{self, merkle_trie};
use crate::utils::statsd_wrapper::StatsdClientWrapper;
use crate::version::version::{EngineVersion, ProtocolFeature};
use alloy_primitives::hex::FromHex;
use alloy_primitives::Address;
use informalsystems_malachitebft_core_types::Round;
use itertools::Itertools;
use merkle_trie::TrieKey;
use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};
use std::str;
use std::string::ToString;
use std::sync::Arc;
use std::time::Duration;
use thiserror::Error;
use tokio::sync::{broadcast, mpsc, oneshot};
use tracing::{debug, error, info, warn};

/// Most non-`BlockConfirmed` events whose ids fit in one block alongside `BlockConfirmed`.
const MAX_EVENTS_BEFORE_BLOCK_CONFIRMED: usize =
    (1 << crate::storage::store::account::SEQUENCE_BITS) - 2;

/// Most `PruneMessage` events one block may emit once `BoundedPruneSweep` is active. A quarter
/// of the event id space, leaving the rest for the block's messages.
const PRUNE_EVENT_BUDGET_PER_BLOCK: usize = 4096;

/// Events a block has produced so far, carried from one transaction's replay to the next.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct BlockEventUsage {
    events: usize,
    prune_events: usize,
}

impl BlockEventUsage {
    fn record(&mut self, events: &[HubEvent]) {
        self.events += events.len();
        self.prune_events += count_prune_events(events);
    }
}

fn count_prune_events(events: &[HubEvent]) -> usize {
    events
        .iter()
        .filter(|event| event.r#type() == proto::HubEventType::PruneMessage)
        .count()
}

#[derive(Error, Debug)]
pub enum EngineError {
    #[error(transparent)]
    TrieError(#[from] trie::errors::TrieError),

    #[error(transparent)]
    StoreError(#[from] HubError),

    #[error("unsupported message type")]
    UnsupportedMessageType(MessageType),

    #[error("merkle trie root hash mismatch")]
    HashMismatch,

    #[error("Unable to get usage count")]
    UsageCountError,

    #[error(transparent)]
    MergeOnchainEventError(#[from] OnchainEventStorageError),

    #[error(transparent)]
    EngineMessageValidationError(#[from] MessageValidationError),

    #[error(transparent)]
    MempoolPollerError(#[from] MempoolPollerError),

    #[error(transparent)]
    BlockEventStoreError(#[from] BlockEventStorageError),

    #[error("Replicator merge error: {0}")]
    ReplicatorError(String),
}

#[derive(Error, Debug, Clone)]
pub enum MessageValidationError {
    #[error("message has no data")]
    NoMessageData,

    #[error("unknown fid")]
    MissingFid,

    #[error("invalid signer")]
    MissingSigner,

    #[error("message type {msg_type} is not in the scope of the gasless signer")]
    GaslessKeyOutOfScope { msg_type: i32 },

    #[error(transparent)]
    MessageValidationError(#[from] validations::error::ValidationError),

    #[error("invalid message type")]
    InvalidMessageType(i32),

    #[error(transparent)]
    StoreError(#[from] HubError),

    #[error("fname is not registered for fid")]
    MissingFname,

    #[error("invalid ethereum address")]
    InvalidEthereumAddress,

    #[error("invalid solana address")]
    InvalidSolanaAddress,

    #[error("address is not part of any verification")]
    AddressNotPartOfVerification,

    #[error("invalid seqnum for block event")]
    InvalidSeqnumForBlockEvent,

    #[error("block event missing body")]
    BlockEventMissingBody,
}

pub struct MergedReplicatorMessage {
    pub fid: u64,
    pub trie_keys: Vec<Vec<u8>>,
    pub hub_event: HubEvent,
}

// Shard state root and the transactions
#[derive(Clone)]
pub struct ShardStateChange {
    pub shard_id: u32,
    pub timestamp: FarcasterTime,
    pub new_state_root: Vec<u8>,
    pub transactions: Vec<Transaction>,
    pub events: Vec<HubEvent>,
    pub version: EngineVersion,
    pub max_block_event_seqnum: u64,
}

#[derive(Clone)]
pub struct Senders {
    pub events_tx: broadcast::Sender<HubEvent>,
}

impl Senders {
    pub fn new() -> Senders {
        let (events_tx, _events_rx) = broadcast::channel::<HubEvent>(10_000); // About 10s of events with full blocks
        Senders { events_tx }
    }
}

#[derive(Debug)]
pub struct PostCommitMessage {
    pub shard_id: u32,
    pub header: proto::ShardHeader,
    pub channel: oneshot::Sender<bool>,
}

#[derive(Clone)]
struct CachedTransaction {
    shard_root: Vec<u8>,
    events: Vec<HubEvent>,
    max_block_event_seqnum: u64,
    block_events_hash: Vec<u8>,
    transactions_hash: Vec<u8>,
    txn: RocksDbTransactionBatch,
}

/// How a `MergeMessage` BlockEvent's message is merged into a data shard's local store.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum ReplayMerge {
    /// The ordinary LWW merge, identical to live admission.
    Normal,
    /// Supersede whatever the local store holds for the message's logical key, without comparing
    /// timestamps: shard 0's consensus order is the last write. Reserved for BlockEvent replay.
    Forced,
}

pub struct ShardEngine {
    shard_id: u32,
    pub network: FarcasterNetwork,
    pub db: Arc<RocksDB>,
    senders: Senders,
    stores: Stores,
    metrics: Metrics,
    pending_txn: Option<CachedTransaction>,
    fname_signer_address: Option<alloy_primitives::Address>,
    post_commit_tx: Option<mpsc::Sender<PostCommitMessage>>,
    pub mempool_poller: MempoolPoller,
}

impl ShardEngine {
    pub async fn new(
        db: Arc<RocksDB>,
        network: proto::FarcasterNetwork,
        trie: merkle_trie::MerkleTrie,
        shard_id: u32,
        store_limits: StoreLimits,
        statsd_client: StatsdClientWrapper,
        max_messages_per_block: u32,
        messages_request_tx: Option<mpsc::Sender<MempoolMessagesRequest>>,
        fname_signer_address: Option<alloy_primitives::Address>,
        post_commit_tx: Option<mpsc::Sender<PostCommitMessage>>,
    ) -> Result<ShardEngine, HubError> {
        Self::new_with_opts(
            db,
            network,
            trie,
            shard_id,
            store_limits,
            statsd_client,
            max_messages_per_block,
            messages_request_tx,
            fname_signer_address,
            post_commit_tx,
            StoreOptions::default(),
        )
        .await
    }

    pub async fn new_with_opts(
        db: Arc<RocksDB>,
        network: proto::FarcasterNetwork,
        trie: merkle_trie::MerkleTrie,
        shard_id: u32,
        store_limits: StoreLimits,
        statsd_client: StatsdClientWrapper,
        max_messages_per_block: u32,
        messages_request_tx: Option<mpsc::Sender<MempoolMessagesRequest>>,
        fname_signer_address: Option<alloy_primitives::Address>,
        post_commit_tx: Option<mpsc::Sender<PostCommitMessage>>,
        store_opts: StoreOptions,
    ) -> Result<ShardEngine, HubError> {
        let stores = Stores::new_with_opts(
            db.clone(),
            shard_id,
            trie,
            store_limits,
            network,
            statsd_client.clone(),
            store_opts,
        );

        // No migrations on devnet (during tests)
        if network != proto::FarcasterNetwork::Devnet {
            let migration_context = MigrationContext {
                db: db.clone(),
                stores: stores.clone(),
            };
            let runner = MigrationRunner::new(migration_context);
            let migration_handle = runner.run_pending_migrations().await?;

            // If there are background migrations, we can optionally store the handle
            // for later checking or cancellation if needed
            if let Some(_background_handle) = migration_handle {
                // Background migrations are running, but we don't block startup
                info!(shard_id, "Background migrations started");
            }
        }

        Ok(ShardEngine {
            shard_id,
            network,
            stores,
            mempool_poller: MempoolPoller {
                shard_id,
                max_messages_per_block,
                messages_request_tx,
                network,
                statsd_client: statsd_client.clone(),
            },
            senders: Senders::new(),
            db,
            metrics: Metrics {
                statsd_client,
                shard_id,
            },
            pending_txn: None,
            fname_signer_address,
            post_commit_tx,
        })
    }

    pub fn shard_id(&self) -> u32 {
        self.shard_id
    }

    pub fn get_stores(&self) -> Stores {
        self.stores.clone()
    }

    pub fn get_senders(&self) -> Senders {
        self.senders.clone()
    }

    pub(crate) fn trie_root_hash(&self) -> Vec<u8> {
        self.stores.trie.root_hash().unwrap()
    }

    pub fn is_read_only(&self) -> bool {
        // For a read-only node, we will never pull from the mempool, so Engines are constructed without a
        // messages_request_tx for read-only nodes
        self.mempool_poller.for_read_node()
    }

    fn prepare_proposal(
        &mut self,
        trie_ctx: &merkle_trie::Context,
        txn_batch: &mut RocksDbTransactionBatch,
        shard_id: u32,
        messages: Vec<MempoolMessage>,
        timestamp: &FarcasterTime,
    ) -> Result<ShardStateChange, EngineError> {
        self.metrics.count(
            "prepare_proposal.recv_messages",
            messages.len() as u64,
            vec![],
        );

        let version = self.version_for(timestamp);
        let mut snapchain_txns = MempoolPoller::create_transactions_from_mempool(messages)?
            .into_iter()
            .filter_map(|mut transaction| {
                // TODO(aditi): In the future, this seems like it should just be a part of the validation logic in replay_snapchain_txn.
                let pending_onchain_events: Vec<OnChainEvent> = transaction
                    .system_messages
                    .iter()
                    .filter_map(|vm| vm.on_chain_event.clone())
                    .collect();

                let maybe_onchainevents =
                    if version.is_enabled(ProtocolFeature::DependentMessagesInBulkSubmit) {
                        pending_onchain_events.as_slice()
                    } else {
                        &[]
                    };

                let storage_slot = self
                    .stores
                    .get_storage_slot_for_fid(transaction.fid, version, true, maybe_onchainevents)
                    .ok()?;

                // Drop events if storage slot is inactive
                if !storage_slot.is_active() {
                    transaction.user_messages = vec![];
                }

                if transaction.system_messages.is_empty() && transaction.user_messages.is_empty() {
                    return None;
                } else {
                    return Some(transaction);
                }
            })
            .collect_vec();

        let mut events = vec![];
        let mut block_usage = BlockEventUsage::default();
        let mut validation_error_count = 0;
        let mut max_block_event_seqnum = self.stores.block_event_store.max_seqnum()?;
        for snapchain_txn in &mut snapchain_txns {
            let (account_root, txn_events, validation_errors, last_block_event_seqnum) = self
                .replay_snapchain_txn(
                    trie_ctx,
                    &snapchain_txn,
                    txn_batch,
                    ProposalSource::Propose,
                    version,
                    timestamp,
                    max_block_event_seqnum,
                    block_usage,
                )?;
            snapchain_txn.account_root = account_root;
            block_usage.record(&txn_events);
            events.extend(txn_events);
            validation_error_count += validation_errors.len();
            max_block_event_seqnum = last_block_event_seqnum;
        }

        self.metrics
            .publish_transaction_counts(&snapchain_txns, ProposalSource::Propose);

        self.metrics.count(
            "validation_errors",
            validation_error_count as u64,
            Metrics::proposal_source_tags(ProposalSource::Propose),
        );

        let new_root_hash = self.stores.trie.root_hash()?;
        let result = ShardStateChange {
            shard_id,
            timestamp: timestamp.clone(),
            version,
            new_state_root: new_root_hash.clone(),
            transactions: snapchain_txns,
            events,
            max_block_event_seqnum,
        };

        Ok(result)
    }

    pub fn version_for(&self, timestamp: &FarcasterTime) -> EngineVersion {
        EngineVersion::version_for(timestamp, self.network)
    }

    pub fn start_round(&mut self, height: Height, _round: Round) {
        self.pending_txn = None;
        self.stores
            .event_handler
            .set_current_height(height.block_number);
    }

    pub fn propose_state_change(
        &mut self,
        shard: u32,
        messages: Vec<MempoolMessage>,
        timestamp: Option<FarcasterTime>,
    ) -> ShardStateChange {
        let now = std::time::Instant::now();
        let mut txn = RocksDbTransactionBatch::new();

        let count_fn = self.metrics.make_count_fn();
        let count_callback = move |read_count: (u64, u64)| {
            count_fn("trie.db_get_count.total", read_count.0, vec![]);
            count_fn("trie.db_get_count.for_propose", read_count.0, vec![]);
            count_fn("trie.mem_get_count.total", read_count.1, vec![]);
            count_fn("trie.mem_get_count.for_propose", read_count.1, vec![]);
        };
        let timestamp = timestamp.unwrap_or_else(FarcasterTime::current);
        let result = self
            .prepare_proposal(
                &merkle_trie::Context::with_callback(count_callback),
                &mut txn,
                shard,
                messages,
                &timestamp,
            )
            .unwrap(); //TODO: don't unwrap()

        // TODO: this should probably operate automatically via drop trait
        self.stores.trie.reload(&self.db).unwrap();

        let block_events_hash = Self::compute_block_events_hash(&result.transactions);
        let transactions_hash = shard_transactions_hash(&result.transactions);

        self.pending_txn = Some(CachedTransaction {
            shard_root: result.new_state_root.clone(),
            events: result.events.clone(),
            txn,
            max_block_event_seqnum: result.max_block_event_seqnum,
            block_events_hash,
            transactions_hash,
        });

        let proposal_duration = now.elapsed();
        self.metrics
            .time_with_shard("propose_time", proposal_duration.as_millis() as u64);

        self.metrics.count("propose.invoked", 1, vec![]);
        result
    }

    fn txn_summary(txn: &Transaction) -> String {
        let mut summary = String::new();
        let fid = format!("fid: {}\n", txn.fid);
        summary += fid.as_str();
        for message in &txn.user_messages {
            let msg_type = message.msg_type().as_str_name();
            let message_summary = format!(
                "message_type: {}, msg_hash: {}\n",
                msg_type,
                hex::encode(&message.hash)
            );
            summary += message_summary.as_str()
        }

        for message in &txn.system_messages {
            let onchain_event_summary = match &message.on_chain_event {
                Some(onchain_event) => {
                    format!(
                        "message_type: onchain_event, type: {}, tx_hash: {}, log_index: {}\n",
                        onchain_event.r#type().as_str_name(),
                        hex::encode(&onchain_event.transaction_hash),
                        onchain_event.log_index
                    )
                }
                None => "".to_string(),
            };
            summary += onchain_event_summary.as_str();

            let fname_transfer_summary =
                match &message.fname_transfer {
                    Some(fname_transfer) => {
                        format!(
                        "message_type: fname_transfer, from_fid: {}, to_fid: {}, username: {:#?}",
                        fname_transfer.from_fid,
                        fname_transfer.id,
                        fname_transfer.proof.as_ref().map(|proof| proof.name.clone())
                    )
                    }
                    None => "".to_string(),
                };
            summary += fname_transfer_summary.as_str()
        }
        summary
    }

    fn txns_summary(transactions: &[Transaction]) -> String {
        let mut summary = String::new();
        for snapchain_txn in transactions {
            summary += Self::txn_summary(snapchain_txn).as_str()
        }
        summary
    }

    fn replay_proposal(
        &mut self,
        trie_ctx: &merkle_trie::Context,
        txn_batch: &mut RocksDbTransactionBatch,
        transactions: &[Transaction],
        shard_root: &[u8],
        source: ProposalSource,
        version: EngineVersion,
        timestamp: &FarcasterTime,
    ) -> Result<(Vec<HubEvent>, u64), EngineError> {
        let now = std::time::Instant::now();
        let mut events = vec![];
        let mut max_block_event_seqnum = self.stores.block_event_store.max_seqnum()?;
        // Validate that the trie is in a good place to start with
        match self.get_last_shard_chunk() {
            None => { // There are places where it's hard to provide a parent hash-- e.g. tests so make this an option and skip validation if not present
            }
            Some(shard_chunk) => match self.stores.trie.root_hash() {
                Err(err) => {
                    warn!(
                        source = source.to_string(),
                        "Unable to compute trie root hash {:#?}", err
                    )
                }
                Ok(root_hash) => {
                    let parent_shard_root = shard_chunk.header.unwrap().shard_root;
                    if root_hash != parent_shard_root {
                        warn!(
                            shard_id = self.shard_id,
                            our_shard_root = hex::encode(&root_hash),
                            parent_shard_root = hex::encode(parent_shard_root),
                            source = source.to_string(),
                            "Parent shard root mismatch"
                        );
                    }
                }
            },
        }

        let mut block_usage = BlockEventUsage::default();
        for snapchain_txn in transactions {
            let (account_root, txn_events, _, last_block_event_seqnum) = self
                .replay_snapchain_txn(
                    trie_ctx,
                    snapchain_txn,
                    txn_batch,
                    source.clone(),
                    version,
                    timestamp,
                    max_block_event_seqnum,
                    block_usage,
                )?;
            // Reject early if account roots fail to match (shard roots will definitely fail)
            if &account_root != &snapchain_txn.account_root {
                warn!(
                    fid = snapchain_txn.fid,
                    new_account_root = hex::encode(&account_root),
                    tx_account_root = hex::encode(&snapchain_txn.account_root),
                    source = source.to_string(),
                    summary = Self::txn_summary(snapchain_txn),
                    num_system_messages = snapchain_txn.system_messages.len(),
                    num_user_messages = snapchain_txn.user_messages.len(),
                    "Account root mismatch"
                );
                return Err(EngineError::HashMismatch);
            }
            block_usage.record(&txn_events);
            events.extend(txn_events);
            max_block_event_seqnum = last_block_event_seqnum;
        }

        let root1 = self.stores.trie.root_hash()?;
        if &root1 != shard_root {
            warn!(
                shard_id = self.shard_id,
                new_shard_root = hex::encode(&root1),
                tx_shard_root = hex::encode(shard_root),
                source = source.to_string(),
                summary = Self::txns_summary(transactions),
                num_txns = transactions.len(),
                "Shard root mismatch"
            );
            return Err(EngineError::HashMismatch);
        }

        let elapsed = now.elapsed();
        self.metrics
            .time_with_shard("replay_proposal_time", elapsed.as_millis() as u64);
        Ok((events, max_block_event_seqnum))
    }

    pub(crate) fn replay_replicator_message(
        &self,
        txn_batch: &mut RocksDbTransactionBatch,
        trie_message: &ShardTrieEntryWithMessage,
        channel_messages_enabled: bool,
    ) -> Result<MergedReplicatorMessage, EngineError> {
        let (hub_event, fid) = match &trie_message.trie_message {
            Some(TrieMessage::UserMessage(m)) => {
                let events = self.merge_message(m, txn_batch, channel_messages_enabled, false)?;
                // This is only expected for deleted
                if events.len() != 1 {
                    return Err(EngineError::ReplicatorError(format!(
                        "Message generated incorrect number of hub events. Message:{:?}\nHubEvents {:?}",
                        trie_message, events
                    )));
                }
                (events[0].clone(), m.fid())
            }
            Some(TrieMessage::OnChainEvent(oe)) => {
                let event = self
                    .stores
                    .onchain_event_store
                    .merge_onchain_event(oe.clone(), txn_batch)?;

                (event, oe.fid)
            }
            Some(TrieMessage::FnameTransfer(f)) => match &f.proof {
                None => {
                    return Err(EngineError::ReplicatorError(format!(
                        "FnameTransfer proof is missing for fname message {:?}",
                        f
                    )));
                }
                Some(p) => {
                    let event = UserDataStore::merge_username_proof(
                        &self.stores.user_data_store,
                        p,
                        txn_batch,
                    )?;
                    (event, p.fid)
                }
            },
            _ => {
                return Err(EngineError::ReplicatorError(format!(
                    "Unknown trie_message type {:?}",
                    trie_message
                )))
            }
        };

        let (inserts, deletes) = TrieKey::for_hub_event(&hub_event);

        if !deletes.is_empty() {
            warn!(
                "Message generated deletes, ignoring them. Message {:?}\nHubEvent {:?}",
                trie_message, hub_event
            );
        }

        Ok(MergedReplicatorMessage {
            fid,
            trie_keys: inserts,
            hub_event,
        })
    }

    // Reset the event id generator to 0. This is used when doing replication, when we're merging in events from another node
    // and not from blocks (so no blockheight to use)
    pub(crate) fn reset_event_id(&self) {
        self.stores.event_handler.set_current_height(0);
    }

    #[cfg(test)]
    pub(crate) fn commit_replicator_message_for_test(
        &mut self,
        message: &proto::Message,
        channel_messages_enabled: bool,
    ) -> Result<(), EngineError> {
        let trie_message = ShardTrieEntryWithMessage {
            trie_message: Some(TrieMessage::UserMessage(message.clone())),
            ..Default::default()
        };
        let mut txn_batch = RocksDbTransactionBatch::new();
        let merged = self.replay_replicator_message(
            &mut txn_batch,
            &trie_message,
            channel_messages_enabled,
        )?;
        self.update_trie(
            &merkle_trie::Context::new(),
            &merged.hub_event,
            &mut txn_batch,
        )?;
        self.db
            .commit(txn_batch)
            .map_err(HubError::from)
            .map_err(EngineError::StoreError)?;
        self.stores.trie.reload(&self.db)?;
        Ok(())
    }

    /// The verification message types successfully merged by a block-event replay, which must
    /// feed the same post-loop prune pass as live merges so a fid's combined pre-V25 + replayed
    /// rows converge to its storage cap.
    ///
    /// Read from the replayed `BlockEvent` rather than from the emitted events, mirroring the
    /// live-merge site, which enrolls `msg.msg_type()` on a successful merge without inspecting
    /// what that merge emitted. Callers must only apply this on the dispatch's `Ok` arm.
    fn replayed_message_type(block_event: &proto::BlockEvent) -> Option<MessageType> {
        match block_event.data.as_ref()?.body.as_ref()? {
            proto::block_event_data::Body::MergeMessageEventBody(body) => {
                Some(body.message.as_ref()?.msg_type())
            }
            _ => None,
        }
    }

    /// Message-type label for a replayed BlockEvent, for logs and metric tags.
    /// A body that carries no message (or a malformed one) reports as `UNKNOWN`
    /// rather than being attributed to a type it may not have.
    fn replayed_message_type_label(block_event: &proto::BlockEvent) -> &'static str {
        Self::replayed_message_type(block_event)
            .map_or("UNKNOWN", |msg_type| msg_type.as_str_name())
    }

    fn replayed_verification_prune_type(block_event: &proto::BlockEvent) -> Option<MessageType> {
        match Self::replayed_message_type(block_event)? {
            msg_type @ (MessageType::VerificationAddEthAddress
            | MessageType::VerificationRemove) => Some(msg_type),
            _ => None,
        }
    }

    fn handle_block_event(
        &mut self,
        trie_ctx: &merkle_trie::Context,
        block_event: &proto::BlockEvent,
        txn_batch: &mut RocksDbTransactionBatch,
        data_shard_block_version: EngineVersion,
    ) -> Result<Vec<HubEvent>, EngineError> {
        let body = block_event
            .data
            .as_ref()
            .ok_or(MessageValidationError::NoMessageData)?
            .body
            .as_ref()
            .ok_or(MessageValidationError::BlockEventMissingBody)?;
        match body {
            proto::block_event_data::Body::MergeMessageEventBody(merge_message_event) => {
                let message = &merge_message_event
                    .message
                    .as_ref()
                    .ok_or(MessageValidationError::BlockEventMissingBody)?;
                let msg_type = message.msg_type();
                // Per-msg-type feature gating and merge strategy for shard-0-hosted user
                // messages, decided together so the two can never disagree about a type. Any
                // future shard-0 feature whose merges propagate via a `MergeMessage` BlockEvent
                // should add its arm here, not at the call site — the call site
                // unconditionally invokes `handle_block_event` so this match is the single
                // place that knows which feature owns which message type. Returning
                // `InvalidMessageType` mirrors `validate_user_message`'s response to the
                // analogous live-admission case, so a pre-feature replay surfaces a `warn!`
                // through the caller's error arm and a downgraded validator never silently
                // merges into a store the rest of the code can't reason about.
                //
                // `Forced` is replay-only and must stay that way: unlike KEY_ADD / KEY_REMOVE,
                // verifications also merge live and via the replicator, and both of those go
                // through `merge_message`'s ordinary LWW path. Shard-0 consensus order is
                // authoritative only for what shard 0 actually ordered.
                let (feature_gate, merge_strategy) = match msg_type {
                    MessageType::LendStorage => {
                        (Some(ProtocolFeature::StorageLending), ReplayMerge::Normal)
                    }
                    MessageType::KeyAdd | MessageType::KeyRemove => {
                        (Some(ProtocolFeature::GaslessSigners), ReplayMerge::Normal)
                    }
                    MessageType::VerificationAddEthAddress | MessageType::VerificationRemove => (
                        Some(ProtocolFeature::VerificationsOnShardZero),
                        ReplayMerge::Forced,
                    ),
                    // Channel messages replay through their slot stores' consensus-order merge.
                    // The BlockEvent timestamp is the authoritative feature-gate input; the
                    // original message timestamp never decides replay reachability.
                    MessageType::ChannelUpdate
                    | MessageType::ChannelMember
                    | MessageType::ChannelPin
                    | MessageType::ChannelModerate => {
                        (Some(ProtocolFeature::ChannelMessages), ReplayMerge::Normal)
                    }
                    _ => (None, ReplayMerge::Normal),
                };
                let mut channel_messages_enabled = false;
                // Same block clock that shard 0 used when it merged this KEY_REMOVE.
                let allow_used_up_nonce = EngineVersion::version_for(
                    &FarcasterTime::new(block_event.block_timestamp()),
                    self.network,
                )
                .is_enabled(ProtocolFeature::KeyRemoveWithUsedUpNonce);
                if let Some(feature) = feature_gate {
                    let block_ts = block_event.block_timestamp();
                    let version =
                        EngineVersion::version_for(&FarcasterTime::new(block_ts), self.network);
                    if !version.is_enabled(feature) {
                        warn!(
                            msg_type = msg_type.into_u8(),
                            seqnum = block_event.seqnum(),
                            block_timestamp = block_ts,
                            "Skipping BlockEvent replay: feature not yet active for block timestamp"
                        );
                        return Err(
                            MessageValidationError::InvalidMessageType(msg_type as i32).into()
                        );
                    }
                    channel_messages_enabled = matches!(
                        msg_type,
                        MessageType::ChannelUpdate
                            | MessageType::ChannelMember
                            | MessageType::ChannelPin
                            | MessageType::ChannelModerate
                    );
                }
                let mut hub_events = match merge_strategy {
                    ReplayMerge::Forced => self.merge_replayed_verification(message, txn_batch)?,
                    ReplayMerge::Normal => self.merge_message(
                        message,
                        txn_batch,
                        channel_messages_enabled,
                        allow_used_up_nonce,
                    )?,
                };
                for event in &hub_events {
                    self.update_trie(trie_ctx, event, txn_batch)?;
                }
                if merge_strategy == ReplayMerge::Forced {
                    // Verification-caused hints belong to the forced replay leg: after V25,
                    // shard-0-routed verifications reach a data shard only here. Append them only
                    // after merge + trie success and never route them through `update_trie`.
                    // `data_shard_block_version` is the block clock already threaded through
                    // `replay_snapchain_txn`, matching the former live-merge call site and the
                    // emitter's internal ChannelOwnershipEvents gate.
                    //
                    // TWO CLOCKS MEET HERE, and only a version-schedule coincidence keeps them
                    // interchangeable. The feature gate above derives its version from the SHARD-0
                    // block timestamp (VerificationsOnShardZero); this call passes the DATA-SHARD
                    // block version (gating ChannelOwnershipEvents). `version::version_test::
                    // test_channel_features_activate_together` pins both features to V25, which is
                    // what makes the pair safe today -- no behavioral test would catch them
                    // drifting apart. If the two features ever activate at different versions,
                    // revisit this: a shard-0 event minted just after one activation can replay
                    // into a data-shard block on the other side of the other.
                    hub_events.extend(self.emit_channel_owner_hints_for_verification(
                        message,
                        txn_batch,
                        data_shard_block_version,
                    ));
                }
                Ok(hub_events)
            }
            proto::block_event_data::Body::MergeOnChainEventEventBody(merge_on_chain_event) => {
                let on_chain_event = merge_on_chain_event
                    .on_chain_event
                    .as_ref()
                    .ok_or(MessageValidationError::BlockEventMissingBody)?;
                // Same gating home as the MergeMessage arm above: any shard-0-fanned BlockEvent
                // type gates here, not at the call site. The inactive path returns
                // `InvalidMessageType` (mirroring the MergeMessage arm) so a pre-feature replay
                // surfaces a `warn!` through the caller's error arm instead of merging into a
                // store the rest of the code can't reason about. The gate ships WITH the type:
                // a type that can merge before its gate exists is a permanent replay divergence.
                let block_ts = block_event.block_timestamp();
                let version =
                    EngineVersion::version_for(&FarcasterTime::new(block_ts), self.network);
                if !version.is_enabled(ProtocolFeature::ChannelOwnershipEvents) {
                    warn!(
                        onchain_event_type = on_chain_event.r#type,
                        seqnum = block_event.seqnum(),
                        block_timestamp = block_ts,
                        "Skipping MergeOnChainEvent BlockEvent replay: feature not yet active for block timestamp"
                    );
                    return Err(
                        MessageValidationError::InvalidMessageType(on_chain_event.r#type).into(),
                    );
                }
                // Feature active: fold the fanned-out event into this shard's own replica.
                // Shard 0 only fans channel-register events today; anything else is warned
                // and dropped (the arm must not assume that forever).
                if on_chain_event.r#type() != OnChainEventType::EventTypeChannelRegister {
                    warn!(
                        onchain_event_type = on_chain_event.r#type,
                        seqnum = block_event.seqnum(),
                        "Skipping MergeOnChainEvent BlockEvent replay: unexpected onchain event type"
                    );
                    return Ok(vec![]);
                }
                // Replica fold: secondary indexes only against this shard's OnchainEventStore
                // — no primary-event write, no trie mutation (the hint contributes zero trie
                // keys, pinned by merkle_trie tests). `Err` propagates to the caller, which
                // warns and continues — same surface as the MergeMessage arm.
                //
                // route_fid(0) is the one data shard that ALSO merges this event via the
                // system-message path, so it folds the event into this same store twice. The
                // LWW comparator is strict `<`: re-applying at the SAME chain position rewrites
                // byte-identical values and still reports the change, so the single-event (and
                // latest-in-a-burst) case hints here exactly as on every fan-out-only shard.
                // But the system-message path leads the fan-out, so for a rapid same-channel
                // burst it can advance this shard's owner index PAST an earlier fanned event;
                // that earlier event then loses the strict-`<` LWW here, writes nothing, and
                // emits no hint on THIS shard (it still hinted on every shard that applies the
                // fan-out alone). Final owner state converges regardless, and the outcome is
                // deterministic per chain history. This per-shard coalescing is exactly what
                // the hint consumer contract documents (see hub_event.proto): the latest update
                // hints everywhere, but no single shard's stream is guaranteed to carry every
                // hint — consumers subscribe to all shards and treat hints as re-read triggers.
                let fold_outcome = match fold_channel_register_replica(
                    &self.stores.onchain_event_store.db,
                    txn_batch,
                    on_chain_event,
                ) {
                    Ok(outcome) => outcome,
                    Err(err) => {
                        // Off-trie replica fold: unlike the trie-backed MergeMessage arm, a
                        // failure here leaves NO shard-root mismatch, so consensus can't flag
                        // the resulting ownership-index drift. Count it and log at error! so
                        // silent divergence is detectable in aggregate rather than buried in
                        // the caller's generic block-event warn. Still propagates to the
                        // caller's warn-and-continue path (control flow unchanged); whether a
                        // fold failure should instead force block-event re-replay is a separate,
                        // consensus-sensitive decision left out of this change.
                        self.metrics
                            .count("channel_owner_replica_fold_failed", 1, vec![]);
                        error!(
                            seqnum = block_event.seqnum(),
                            block_number = on_chain_event.block_number,
                            log_index = on_chain_event.log_index,
                            onchain_event_type = on_chain_event.r#type,
                            "channel-owner replica fold failed; ownership index may be stale on this shard: {}",
                            err.to_string()
                        );
                        return Err(err.into());
                    }
                };
                match fold_outcome {
                    None => Ok(vec![]),
                    Some(change) => {
                        // Emit exactly one hint. `commit_transaction` assigns its event id
                        // (a normal incrementing seq via HubEventIdGenerator's wildcard arm)
                        // and persists it, exactly as the store merge paths do for their
                        // events — so the hint is subscriber-visible on this shard's stream.
                        let mut hint = HubEvent::new_event(
                            HubEventType::ChannelOwnerChangeHint,
                            hub_event::Body::ChannelOwnerChangeHintBody(
                                proto::ChannelOwnerChangeHintBody {
                                    channel_key: change.channel_key,
                                    owner_address: change.owner_address,
                                    cause: change.cause as i32,
                                },
                            ),
                        );
                        let id = match self
                            .stores
                            .event_handler
                            .commit_transaction(txn_batch, &mut hint)
                        {
                            Ok(id) => id,
                            Err(err) => {
                                // The owner index already advanced in this txn_batch, but the
                                // hint — the re-read trigger — failed to persist. If nothing
                                // else touches this channel, consumers get no signal to re-read,
                                // so surface it at error! with a distinct counter. Propagates as
                                // before (caller warns and continues).
                                self.metrics
                                    .count("channel_owner_hint_commit_failed", 1, vec![]);
                                error!(
                                    seqnum = block_event.seqnum(),
                                    block_number = on_chain_event.block_number,
                                    log_index = on_chain_event.log_index,
                                    "channel-owner hint persist failed; owner index advanced but no hint emitted on this shard: {}",
                                    err.to_string()
                                );
                                return Err(err.into());
                            }
                        };
                        hint.id = id;
                        Ok(vec![hint])
                    }
                }
            }
            proto::block_event_data::Body::HeartbeatEventBody(_) => Ok(vec![]),
        }
    }

    /// Per-verification cap on channel-owner hints. An unbounded fan-out could let a
    /// single verification exhaust the shared 16384/block HubEvent id budget (see the
    /// hook's SHARED-BUDGET COUPLING note). One verification's hints must stay a small
    /// fraction of that budget so a single message can never approach exhaustion; 256
    /// is ~1.6% of the budget, far above any plausible single-owner channel count, and
    /// well below the block-safety threshold. An address owning more than this has its
    /// hint set truncated in ascending key order (deterministic across nodes);
    /// consumers reconcile the full set via `GetChannelOwner`.
    pub(crate) const MAX_CHANNEL_OWNER_HINTS_PER_VERIFICATION: usize = 256;

    /// Emit `ChannelOwnerChangeHint` HubEvents for a just-merged Ethereum
    /// verification whose verified address owns one or more channels, by scanning
    /// THIS shard's own ByOwnerAddress replica (the trie-free ownership index built
    /// by the channel-register block-event fold). Called only after a successful forced
    /// verification replay and its trie update.
    ///
    /// STRUCTURAL SAFETY CONTRACT (the rule this hook lives or dies by): this
    /// hook never sees the merge result, `validation_errors`, or the trie, so it
    /// cannot change what merged or the shard root *directly*. Its effects are: (1) the
    /// `Vec<HubEvent>` it returns, which the caller `events.extend(...)`s, and (2) the
    /// trie-free hint events it commits into the caller's `txn_batch` via
    /// `commit_transaction`. Every error — a missing/malformed body, a replica
    /// read/decode error, an event-persist error — is swallowed with a `warn!` and
    /// yields fewer hints, never an `Err`, never a panic on message/body data. Do NOT
    /// add a `?`, an `Err` early-return, or an unwrap on message/body data here. (The
    /// one non-message panic path, `commit_transaction`'s poisoned-mutex
    /// `lock().unwrap()`, is shared with the whole merge/replay machinery and would already have
    /// aborted upstream — this hook adds no new panic surface.)
    ///
    /// SHARED-BUDGET COUPLING — bounded by a per-verification cap. Effect (2) advances
    /// the block-scoped, 14-bit `HubEventIdGenerator` sequence (`SEQUENCE_BITS`, 16384
    /// events/block) that this hook SHARES with the replay loop and the mandatory
    /// `BlockConfirmed` commit. An
    /// unbounded fan-out (one verification → N hints for N owned channels) would let a
    /// single verification against an address owning ~16k channels exhaust that shared
    /// budget within the block — failing later merges (`commit_transaction(...)?`) and
    /// tripping `BlockConfirmed`'s `.unwrap()`. So the fan-out is capped at
    /// `MAX_CHANNEL_OWNER_HINTS_PER_VERIFICATION`: one verification can never draw more
    /// than a small fraction of the block budget, restoring the property that flooding
    /// requires many independently rate-limited messages. Truncation is contract-legal
    /// — the amended `hub_event.proto` already tells consumers a shard may not carry
    /// every hint; they reconcile via `GetChannelOwner`. Hints emit in ascending key
    /// order, so WHICH channels survive truncation is deterministic across all nodes.
    /// (The pre-existing `BlockConfirmed` `.unwrap()` fragility is a separate,
    /// out-of-scope follow-up.)
    ///
    /// Hints are deliberately NOT trie-indexed. The sibling `merge_events` flow
    /// through the `update_trie` loop at the call site; these hints are appended to
    /// `events` strictly AFTER that loop and never reach `update_trie`.
    /// `for_hub_event` pins `ChannelOwnerChangeHintBody` to zero trie keys, so a
    /// hint contributes nothing to the shard root (asserted by the trie-discipline
    /// test). The address is Ethereum-only: the replica stores validated 20-byte EVM
    /// addresses, and Solana verifications never own channels, so they take no hint.
    ///
    /// `pub(crate)` only so tests can pin the two edges unreachable through any
    /// running network: the pre-V25 gate and the Solana-protocol skip. The V25 fork
    /// both opens the gate AND enables the replica fold, so no live network ever has
    /// a populated replica with the feature off — that state exists only when the
    /// hook is called directly with an explicit pre-V25 `version`. Its single production caller
    /// is the successful forced-verification replay leg.
    pub(crate) fn emit_channel_owner_hints_for_verification(
        &self,
        msg: &proto::Message,
        txn_batch: &mut RocksDbTransactionBatch,
        version: EngineVersion,
    ) -> Vec<HubEvent> {
        self.emit_channel_owner_hints_for_verification_capped(
            msg,
            txn_batch,
            version,
            Self::MAX_CHANNEL_OWNER_HINTS_PER_VERIFICATION,
        )
    }

    /// Cap-parameterized body of [`Self::emit_channel_owner_hints_for_verification`].
    /// `max` is `MAX_CHANNEL_OWNER_HINTS_PER_VERIFICATION` in the single production
    /// call (the public wrapper above); it is a parameter, and this is `pub(crate)`,
    /// ONLY so a test can drive the truncation path at a small `max` without
    /// registering hundreds of channels. Do not call this from production with any
    /// other value.
    pub(crate) fn emit_channel_owner_hints_for_verification_capped(
        &self,
        msg: &proto::Message,
        txn_batch: &mut RocksDbTransactionBatch,
        version: EngineVersion,
        max: usize,
    ) -> Vec<HubEvent> {
        if !version.is_enabled(ProtocolFeature::ChannelOwnershipEvents) {
            return vec![];
        }

        // Extract (verified address, cause) for Ethereum verification add/remove
        // only. Any missing/malformed body warns and skips; a non-Ethereum protocol
        // (or any other message type) silently takes no hint.
        let body = msg.data.as_ref().and_then(|data| data.body.as_ref());
        let (address, cause) = match msg.msg_type() {
            MessageType::VerificationAddEthAddress => match body {
                Some(Body::VerificationAddAddressBody(add)) => {
                    if add.protocol() != Protocol::Ethereum {
                        return vec![];
                    }
                    (
                        add.address.clone(),
                        proto::ChannelOwnerChangeCause::VerificationAdd,
                    )
                }
                _ => {
                    warn!(
                        fid = msg.fid(),
                        hash = msg.hex_hash(),
                        "Skipping channel-owner hints: VerificationAdd with missing/malformed body"
                    );
                    return vec![];
                }
            },
            MessageType::VerificationRemove => match body {
                Some(Body::VerificationRemoveBody(remove)) => {
                    if remove.protocol() != Protocol::Ethereum {
                        return vec![];
                    }
                    (
                        remove.address.clone(),
                        proto::ChannelOwnerChangeCause::VerificationRemove,
                    )
                }
                _ => {
                    warn!(
                        fid = msg.fid(),
                        hash = msg.hex_hash(),
                        "Skipping channel-owner hints: VerificationRemove with missing/malformed body"
                    );
                    return vec![];
                }
            },
            _ => return vec![],
        };

        // Scan this shard's own ByOwnerAddress replica in ascending key order — the
        // pinned deterministic hint order — emitting at most `max` hints. The cap
        // bounds the fan-out so one verification can never approach the shared
        // 16384/block event-id budget; truncation is contract-legal and, because
        // emission is ascending-key, deterministic across nodes. Every read/persist
        // error is swallowed with a `warn!`: the merge has
        // already committed and stays untouchable.
        let mut hints = vec![];
        let mut page_token: Option<Vec<u8>> = None;
        'scan: loop {
            let page_options = PageOptions {
                page_token: page_token.take(),
                ..PageOptions::default()
            };
            let (channel_keys, next_page_token) = match get_channel_keys_by_owner_address(
                &self.stores.onchain_event_store.db,
                &address,
                &page_options,
            ) {
                Ok(page) => page,
                Err(err) => {
                    warn!(
                        fid = msg.fid(),
                        hash = msg.hex_hash(),
                        "Skipping remaining channel-owner hints: replica scan failed: {:?}",
                        err
                    );
                    break;
                }
            };

            for channel_key in channel_keys {
                // Cap the fan-out. `hints.len()` counts hints ACTUALLY emitted — a
                // persist failure doesn't consume an event id, so it doesn't count
                // toward the budget the cap protects. On reaching the cap, `warn!`
                // once and stop the scan; the merge is unaffected and consumers
                // reconcile the untruncated ownership set via `GetChannelOwner`.
                if hints.len() >= max {
                    // Signal that a verified address owns more channels than the
                    // per-verification cap, so the aggregate-budget pressure behind
                    // this cap is observable before it ever approaches a block-level
                    // event-id exhaustion (see `block_hub_event_total`).
                    self.metrics
                        .count("channel_owner_hints.truncated", 1, vec![]);
                    warn!(
                        fid = msg.fid(),
                        hash = msg.hex_hash(),
                        owner_address = hex::encode(&address),
                        cap = max,
                        "Truncating channel-owner hints: verified address owns more channels than the per-verification cap"
                    );
                    break 'scan;
                }

                let mut hint = HubEvent::new_event(
                    HubEventType::ChannelOwnerChangeHint,
                    hub_event::Body::ChannelOwnerChangeHintBody(
                        proto::ChannelOwnerChangeHintBody {
                            channel_key,
                            owner_address: address.clone(),
                            cause: cause as i32,
                        },
                    ),
                );
                // `commit_transaction` assigns the id (a normal incrementing seq via
                // HubEventIdGenerator's wildcard arm) and persists the hint so it is
                // subscriber-visible — the same machinery every store merge path uses.
                // A persist error skips just this hint; it never propagates.
                match self
                    .stores
                    .event_handler
                    .commit_transaction(txn_batch, &mut hint)
                {
                    Ok(_) => hints.push(hint),
                    Err(err) => {
                        warn!(
                            fid = msg.fid(),
                            hash = msg.hex_hash(),
                            "Skipping a channel-owner hint: event persist failed: {:?}",
                            err
                        );
                    }
                }
            }

            // A present token means "call again" but does not guarantee more results
            // (a page that fills exactly on the last entry yields one final empty
            // page); a `None` token means the sequence was fully enumerated. The
            // token strictly advances past the last scanned key, so this terminates.
            match next_page_token {
                Some(token) => page_token = Some(token),
                None => break,
            }
        }

        // Fan-out size of this single emission (channels owned by the verified
        // address, capped at `max`). Emitted as a distribution so p95/max show how
        // large real emissions get — the leading indicator for aggregate event-id
        // budget pressure, and a superset of the truncation counter (max nears the
        // cap before anything truncates). Recorded on every reached-scan emission,
        // including the common zero-hint case (address owns no channels).
        self.metrics
            .time_with_shard("channel_owner_hints.per_emission", hints.len() as u64);

        hints
    }

    pub(crate) fn replay_snapchain_txn(
        &mut self,
        trie_ctx: &merkle_trie::Context,
        snapchain_txn: &Transaction,
        txn_batch: &mut RocksDbTransactionBatch,
        source: ProposalSource,
        version: EngineVersion,
        timestamp: &FarcasterTime,
        mut last_block_event_seqnum: u64,
        block_usage: BlockEventUsage,
    ) -> Result<(Vec<u8>, Vec<HubEvent>, Vec<MessageValidationError>, u64), EngineError> {
        let now = std::time::Instant::now();
        let total_user_messages = snapchain_txn.user_messages.len();
        let total_system_messages = snapchain_txn.system_messages.len();
        let mut user_messages_count = 0;
        let mut system_messages_count = 0;
        let mut onchain_events_count = 0;
        let mut merged_fnames_count = 0;
        let mut merged_messages_count = 0;
        let mut pruned_messages_count = 0;
        let mut revoked_messages_count = 0;
        let mut events = vec![];
        let mut message_types_to_prune = HashSet::new();
        let mut revoked_signers = HashSet::new();

        let mut validation_errors = vec![];

        // System messages first, then user messages and finally prunes

        // Sort system_messages to process OnChainEvents first in their canonical order,
        // followed by FnameTransfers sorted by timestamp.
        let mut sorted_system_messages = snapchain_txn.system_messages.clone();
        sorted_system_messages.sort_by(|a, b| {
            match (&a.on_chain_event, &b.on_chain_event) {
                (Some(event_a), Some(event_b)) => {
                    // Both are OnChainEvents, sort by block_number then log_index.
                    (event_a.block_number, event_a.log_index)
                        .cmp(&(event_b.block_number, event_b.log_index))
                }
                (Some(_), None) => Ordering::Less, // OnChainEvents come before FnameTransfers.
                (None, Some(_)) => Ordering::Greater, // FnameTransfers come after OnChainEvents.
                (None, None) => Ordering::Equal,   // Both are FnameTransfers, sort equal
            }
        });
        for msg in sorted_system_messages {
            if let Some(onchain_event) = &msg.on_chain_event {
                if onchain_event.r#type() == OnChainEventType::EventTypeTierPurchase
                    && !version.is_enabled(ProtocolFeature::FarcasterPro)
                {
                    warn!("Saw tier purchase while feature isn't active");
                    continue;
                }

                if onchain_event.r#type() == OnChainEventType::EventTypeChannelRegister
                    && !version.is_enabled(ProtocolFeature::ChannelRegistrations)
                {
                    warn!(
                        block_number = onchain_event.block_number,
                        log_index = onchain_event.log_index,
                        chain_id = onchain_event.chain_id,
                        "Saw channel register event while feature isn't active"
                    );
                    continue;
                }

                if version.is_enabled(ProtocolFeature::UniqueOnchainEventTrieKeys)
                    && self.stores.trie.exists(
                        trie_ctx,
                        &self.db,
                        &TrieKey::for_onchain_event(onchain_event),
                    )?
                {
                    if source != ProposalSource::Simulate {
                        warn!(
                            fid = onchain_event.fid,
                            block_number = onchain_event.block_number,
                            log_index = onchain_event.log_index,
                            "Skipping onchain event whose trie key is already present"
                        );
                    }
                    continue;
                }

                let event = self
                    .stores
                    .onchain_event_store
                    .merge_onchain_event(onchain_event.clone(), txn_batch);

                match event {
                    Ok(hub_event) => {
                        onchain_events_count += 1;
                        self.update_trie(trie_ctx, &hub_event, txn_batch)?;
                        events.push(hub_event.clone());
                        system_messages_count += 1;
                        match &onchain_event.body {
                            Some(proto::on_chain_event::Body::SignerEventBody(signer_event)) => {
                                if Self::should_revoke_signer(&signer_event, version) {
                                    revoked_signers.insert(signer_event.key.clone());
                                }
                            }
                            _ => {}
                        }
                    }
                    Err(err) => {
                        if source != ProposalSource::Simulate {
                            warn!("Error merging onchain event: {:?}", err);
                        }
                    }
                }
            }
            if let Some(fname_transfer) = &msg.fname_transfer {
                match &fname_transfer.proof {
                    None => {
                        if source != ProposalSource::Simulate {
                            warn!(
                                fid = snapchain_txn.fid,
                                id = fname_transfer.id,
                                "Fname transfer has no proof"
                            );
                        }
                    }
                    Some(proof) => {
                        match verification::validate_fname_transfer(
                            fname_transfer,
                            self.network,
                            self.fname_signer_address,
                        ) {
                            Ok(_) => {
                                let event = UserDataStore::merge_username_proof(
                                    &self.stores.user_data_store,
                                    proof,
                                    txn_batch,
                                );
                                match event {
                                    Ok(hub_event) => {
                                        merged_fnames_count += 1;
                                        self.update_trie(
                                            &merkle_trie::Context::new(),
                                            &hub_event,
                                            txn_batch,
                                        )?;
                                        events.push(hub_event.clone());
                                        system_messages_count += 1;
                                    }
                                    Err(err) => {
                                        if source != ProposalSource::Simulate {
                                            warn!("Error merging fname transfer: {:?}", err);
                                        }
                                    }
                                }
                                // If the name was transfered from an existing fid, we need to make sure to revoke any existing username UserDataAdd
                                if fname_transfer.from_fid > 0 {
                                    let existing_username = self.get_user_data_by_fid_and_type(
                                        fname_transfer.from_fid,
                                        proto::UserDataType::Username,
                                    );
                                    if existing_username.is_ok() {
                                        let existing_username = existing_username.unwrap();
                                        let event = self
                                            .stores
                                            .user_data_store
                                            .revoke(&existing_username, txn_batch);
                                        match event {
                                            Ok(hub_event) => {
                                                revoked_messages_count += 1;
                                                self.update_trie(
                                                    &merkle_trie::Context::new(),
                                                    &hub_event,
                                                    txn_batch,
                                                )?;
                                                events.push(hub_event.clone());
                                            }
                                            Err(err) => {
                                                if source != ProposalSource::Simulate {
                                                    warn!(
                                                        "Error revoking existing username: {:?}",
                                                        err
                                                    );
                                                }
                                            }
                                        }
                                    }
                                }
                            }
                            Err(err) => {
                                if source != ProposalSource::Simulate {
                                    warn!("Error validating fname transfer: {:?}", err);
                                }
                            }
                        }
                    }
                }
            }

            if let Some(block_event) = &msg.block_event {
                // TODO(aditi): Validate hash and insert into any other relevant stores and trie if the message is relevant
                if version.is_enabled(ProtocolFeature::ReadDataFromShardZero) {
                    if block_event.seqnum() == last_block_event_seqnum + 1 {
                        if let Err(err) = self
                            .stores
                            .block_event_store
                            .put_block_event(block_event, txn_batch)
                        {
                            error!(
                                seqnum = block_event.seqnum().to_string(),
                                "Error merging block event: {}",
                                err.to_string()
                            );
                        } else {
                            last_block_event_seqnum += 1;
                        }

                        // Per-feature merge gating lives inside `handle_block_event` (one match
                        // arm per shard-0-hosted user-message type); adding a new shard-0
                        // feature edits the dispatch function, not this site.
                        //
                        // Pruning is the one exception: only verifications are enrolled below,
                        // because they are the only replayed shard-0 type with a live prune arm
                        // (`prune_messages` already no-ops LendStorage and keys, so enrolling
                        // those would be inert rather than harmful). A new shard-0 type that
                        // gains a prune arm must opt in here too.
                        match self.handle_block_event(trie_ctx, block_event, txn_batch, version) {
                            Ok(hub_events) => {
                                message_types_to_prune
                                    .extend(Self::replayed_verification_prune_type(block_event));
                                info!(
                                    num_hub_events = hub_events.len(),
                                    seqnum = block_event.seqnum(),
                                    fid = snapchain_txn.fid,
                                    "Merged block event"
                                );
                                events.extend(hub_events)
                            }
                            Err(err) => {
                                // A dropped replay is not recoverable: the seqnum has
                                // already advanced, and nothing re-drives a decided
                                // shard-0 event. If every node fails identically the
                                // shard roots still agree, so consensus cannot flag the
                                // resulting replica gap — this log and counter are the
                                // only signal that a data shard is now missing a row
                                // shard 0 holds. If the failure is node-local instead
                                // (transient I/O, a corrupt counter on one host), the
                                // skipped `update_trie` moves this shard's root and the
                                // node fails validation against its peers, so the
                                // structured fields below are what connect that mismatch
                                // back to its cause.
                                //
                                // Log-and-continue is the settled behavior here, not a
                                // deferral. Propagating instead — a replica refusing to
                                // commit an event it cannot apply — was considered and
                                // rejected on two grounds. A deterministic failure fails
                                // identically on every node, so propagating would halt the
                                // chain rather than isolate one bad replica; and a
                                // node-local failure already self-reports, because the
                                // skipped `update_trie` diverges this node's root from its
                                // peers'. Reaching this arm at all is expected to be
                                // vanishingly rare, which is what makes an error-level
                                // signal proportionate to it. Revisit only with evidence
                                // that it fires in practice.
                                let msg_type = Self::replayed_message_type_label(block_event);
                                self.metrics.count(
                                    "block_event.replay_failed",
                                    1,
                                    vec![("msg_type", msg_type)],
                                );
                                error!(
                                    seqnum = block_event.seqnum(),
                                    block_timestamp = block_event.block_timestamp(),
                                    msg_type,
                                    fid = snapchain_txn.fid,
                                    "Error merging block event; this shard's replica is now missing a row shard 0 holds: {}",
                                    err.to_string()
                                );
                            }
                        }
                    } else {
                        // Terminal for replay on this shard, not a single dropped row:
                        // `last_block_event_seqnum` never advances past a gap, so every
                        // later event fails this same check. The shard keeps serving
                        // reads while its shard-0-derived state is frozen at this point,
                        // which is why this is an error! with its own counter rather
                        // than sharing the merge-failure signal above.
                        self.metrics.count(
                            "block_event.replay_out_of_order",
                            1,
                            vec![("msg_type", Self::replayed_message_type_label(block_event))],
                        );
                        error!(
                            seqnum = block_event.seqnum(),
                            last_block_event_seqnum,
                            fid = snapchain_txn.fid,
                            "Block event is not next in sequence; block event replay on this shard is stalled from here"
                        )
                    }
                }
            }
        }

        for key in revoked_signers {
            let result = self
                .stores
                .revoke_messages(snapchain_txn.fid, &key, txn_batch);
            match result {
                Ok(revoke_events) => {
                    for event in revoke_events {
                        revoked_messages_count += 1;
                        self.update_trie(trie_ctx, &event, txn_batch)?;
                        events.push(event.clone());
                    }
                }
                Err(err) => {
                    if source != ProposalSource::Simulate {
                        warn!(
                            fid = snapchain_txn.fid,
                            key = hex::encode(key),
                            "Error revoking signer: {:?}",
                            err
                        );
                    }
                }
            }
        }

        // Sort the user messages so that all dependent messages are processed in order
        let mut sorted_user_messages = snapchain_txn.user_messages.clone();
        // Older nodes drop added fields from `data` when they decode a block, so they store and
        // emit its messages without them. Do the same, so these messages match.
        for data in sorted_user_messages
            .iter_mut()
            .filter_map(|msg| msg.data.as_mut())
        {
            drop_unknown_data_fields(data, version);
        }
        sorted_user_messages.sort_by(|a, b| {
            fn get_message_priority(msg: &proto::Message) -> u8 {
                let msg_type = msg.msg_type();
                match msg_type {
                    MessageType::VerificationAddEthAddress => 1,
                    MessageType::UsernameProof => 2,
                    MessageType::UserDataAdd => {
                        if let Some(Body::UserDataBody(body)) = &msg.data.as_ref().unwrap().body {
                            let user_data_type = body.r#type();
                            if user_data_type == UserDataType::Username
                                || user_data_type == UserDataType::UserDataPrimaryAddressEthereum
                                || user_data_type == UserDataType::UserDataPrimaryAddressSolana
                            {
                                return 3; // Dependent UserData types
                            }
                        }
                        4 // Other UserDataAdd types
                    }
                    _ => 5, // All other message types
                }
            }

            let priority_a = get_message_priority(a);
            let priority_b = get_message_priority(b);

            // Message priority first, then timestamp. Messages without `data` sort first and are
            // rejected by validation below.
            priority_a.cmp(&priority_b).then_with(|| {
                let timestamp = |msg: &proto::Message| msg.data.as_ref().map(|data| data.timestamp);
                timestamp(a).cmp(&timestamp(b))
            })
        });

        for msg in &sorted_user_messages {
            // Errors are validated based on the shard root
            match self.validate_user_message(msg, timestamp, version, txn_batch) {
                Ok(()) => {
                    let result = self.merge_message(
                        msg,
                        txn_batch,
                        version.is_enabled(ProtocolFeature::ChannelMessages),
                        version.is_enabled(ProtocolFeature::KeyRemoveWithUsedUpNonce),
                    );
                    match result {
                        Ok(merge_events) => {
                            for event in &merge_events {
                                merged_messages_count += 1;
                                self.update_trie(trie_ctx, &event, txn_batch)?;
                                user_messages_count += 1;
                            }
                            events.extend(merge_events.clone());
                            message_types_to_prune.insert(msg.msg_type());
                        }
                        Err(err) => {
                            if source != ProposalSource::Simulate {
                                warn!(
                                    fid = msg.fid(),
                                    hash = msg.hex_hash(),
                                    "Error merging message: {:?}",
                                    err
                                );
                            }
                            validation_errors.push(err.clone());
                            let mut merge_failure = HubEvent::from_validation_error(err, msg);
                            let _ = self
                                .stores
                                .event_handler
                                .commit_transaction(txn_batch, &mut merge_failure);
                            events.push(merge_failure);
                        }
                    }
                }
                Err(err) => {
                    if source != ProposalSource::Simulate {
                        warn!(
                            fid = msg.fid(),
                            hash = msg.hex_hash(),
                            "Error validating user message: {:?}",
                            err
                        );
                    }
                    validation_errors.push(err.clone());
                    let mut merge_failure = HubEvent::from_validation_error(err, msg);
                    let _ = self
                        .stores
                        .event_handler
                        .commit_transaction(txn_batch, &mut merge_failure);
                    events.push(merge_failure);
                }
            }
        }

        // Sweeps share the block's event budget, so whether a later sweep fits depends on
        // the earlier ones. Iterate in a fixed order or nodes can disagree on what was pruned.
        let mut message_types_to_prune: Vec<MessageType> =
            message_types_to_prune.into_iter().collect();
        message_types_to_prune.sort_by_key(|msg_type| *msg_type as i32);
        for msg_type in message_types_to_prune {
            let fid = snapchain_txn.fid;
            let events_left =
                MAX_EVENTS_BEFORE_BLOCK_CONFIRMED.saturating_sub(block_usage.events + events.len());
            let limit = if version.is_enabled(ProtocolFeature::BoundedPruneSweep) {
                let prune_events_left = PRUNE_EVENT_BUDGET_PER_BLOCK
                    .saturating_sub(block_usage.prune_events + count_prune_events(&events));
                SweepLimit::AtMost(prune_events_left.min(events_left) as u32)
            } else {
                // Before the gate, a sweep that does not fit in the block's remaining event
                // ids is skipped whole.
                SweepLimit::AllOrNothing(events_left as u32)
            };
            let result = self.prune_messages(fid, msg_type, txn_batch, &version, limit);
            match result {
                Ok(pruned_events) => {
                    for event in pruned_events {
                        pruned_messages_count += 1;
                        self.update_trie(trie_ctx, &event, txn_batch)?;
                        events.push(event.clone());
                    }
                }
                Err(err) => {
                    if source != ProposalSource::Simulate {
                        warn!(
                            fid = fid,
                            msg_type = msg_type.into_u8(),
                            "Error pruning messages: {:?}",
                            err
                        );
                    }
                }
            }
        }

        let result = self.handle_delete_side_effects(&version, &events, txn_batch);
        match result {
            Ok(revoke_events) => {
                for event in revoke_events {
                    revoked_messages_count += 1;
                    self.update_trie(trie_ctx, &event, txn_batch)?;
                    events.push(event);
                }
            }
            Err(err) => {
                if source != ProposalSource::Simulate {
                    warn!("Error handling delete side effects: {:?}", err);
                }
            }
        }

        let account_root =
            self.stores
                .trie
                .get_hash(&self.db, txn_batch, &TrieKey::for_fid(snapchain_txn.fid))?;

        debug!(
            shard_id = self.shard_id,
            fid = snapchain_txn.fid,
            num_user_messages = total_user_messages,
            num_system_messages = total_system_messages,
            user_messages_merged = user_messages_count,
            system_messages_merged = system_messages_count,
            onchain_events_merged = onchain_events_count,
            fnames_merged = merged_fnames_count,
            messages_merged = merged_messages_count,
            messages_pruned = pruned_messages_count,
            messages_revoked = revoked_messages_count,
            validation_errors = validation_errors.len(),
            new_account_root = hex::encode(&account_root),
            tx_account_root = hex::encode(&snapchain_txn.account_root),
            source = source.to_string(),
            last_block_event_seqnum,
            "Replayed transaction"
        );
        let elapsed = now.elapsed();
        self.metrics
            .time_with_shard("replay_txn_time_us", elapsed.as_micros() as u64);

        // Return the new account root hash
        Ok((
            account_root,
            events,
            validation_errors,
            last_block_event_seqnum,
        ))
    }

    /// Checks if a removed verification was set as the user's primary address and revokes it if necessary.
    ///
    /// When a verification is removed from a user's account, this function ensures that if the
    /// removed address was also set as their primary address (for either Ethereum or Solana),
    /// the primary address setting is also revoked to maintain consistency.
    ///
    fn check_and_revoke_primary_address(
        &mut self,
        fid: u64,
        deleted_verification: &proto::VerificationAddAddressBody,
        txn_batch: &mut RocksDbTransactionBatch,
    ) -> Result<Vec<HubEvent>, MessageValidationError> {
        // Determine protocol, parse address, and get user data type in one match
        let (parsed_address, user_data_type) = match deleted_verification.protocol {
            x if x == proto::Protocol::Ethereum as i32 => (
                Address::from_slice(&deleted_verification.address).to_checksum(None),
                UserDataType::UserDataPrimaryAddressEthereum,
            ),
            x if x == proto::Protocol::Solana as i32 => (
                bs58::encode(&deleted_verification.address).into_string(),
                UserDataType::UserDataPrimaryAddressSolana,
            ),
            _ => return Err(MessageValidationError::AddressNotPartOfVerification),
        };

        // Check if this address is set as the primary address
        let user_data_result = UserDataStore::get_user_data_by_fid_and_type(
            &self.stores.user_data_store,
            fid,
            user_data_type,
        );

        if let Ok(user_data) = user_data_result {
            if let Some(data_ref) = &user_data.data {
                if let Some(Body::UserDataBody(body)) = &data_ref.body {
                    if body.value == parsed_address {
                        let revoke_hub_event =
                            self.stores.user_data_store.revoke(&user_data, txn_batch)?;
                        return Ok(vec![revoke_hub_event]);
                    }
                }
            }
        }
        Ok(vec![])
    }

    /// Takes a list of merge events of type VerificationAddAddress and revokes the user's primary address
    /// if it was deleted as part of a verification remove message.
    fn handle_delete_side_effects(
        &mut self,
        version: &EngineVersion,
        events: &[HubEvent],
        txn_batch: &mut RocksDbTransactionBatch,
    ) -> Result<Vec<HubEvent>, EngineError> {
        if !version.is_enabled(ProtocolFeature::PrimaryAddresses) {
            return Ok(vec![]);
        }

        // Process verification removal hooks
        // Look for any events with deleted verification messages. We use this as a trigger to revoke
        // the user's primary address if it was deleted as part of a verification remove message.
        let mut revoke_events = Vec::new();
        for event in events {
            if let Some(hub_event::Body::MergeMessageBody(merge_body)) = &event.body {
                for deleted_message in &merge_body.deleted_messages {
                    let data = deleted_message
                        .data
                        .as_ref()
                        .ok_or(MessageValidationError::NoMessageData)?;
                    match &data.body {
                        Some(Body::VerificationAddAddressBody(body)) => {
                            let new_revoke_events = self.check_and_revoke_primary_address(
                                deleted_message.fid(),
                                body,
                                txn_batch,
                            )?;
                            revoke_events.extend(new_revoke_events);
                        }
                        _ => continue,
                    }
                }
            }
        }
        Ok(revoke_events)
    }

    fn merge_message(
        &self,
        msg: &proto::Message,
        txn_batch: &mut RocksDbTransactionBatch,
        channel_messages_enabled: bool,
        allow_used_up_nonce: bool,
    ) -> Result<Vec<proto::HubEvent>, MessageValidationError> {
        let now = std::time::Instant::now();
        let data = msg
            .data
            .as_ref()
            .ok_or(MessageValidationError::NoMessageData)?;
        let mt = MessageType::try_from(data.r#type)
            .or(Err(MessageValidationError::InvalidMessageType(data.r#type)))?;

        let version =
            EngineVersion::version_for(&FarcasterTime::new(data.timestamp as u64), self.network);
        let gasless_enabled = version.is_enabled(ProtocolFeature::GaslessSigners);
        // Version-gated merge decisions (e.g. type-scoped link compaction under
        // ProtocolFeature::BlockLinks) are made inside each store's StoreDef from this context.
        let ctx = MergeContext { version };

        let event = match mt {
            MessageType::CastAdd | MessageType::CastRemove => vec![self
                .stores
                .cast_store
                .merge(msg, txn_batch, &ctx)
                .map_err(|e| MessageValidationError::StoreError(e))?],
            MessageType::LinkAdd | MessageType::LinkRemove | MessageType::LinkCompactState => {
                vec![self
                    .stores
                    .link_store
                    .merge(msg, txn_batch, &ctx)
                    .map_err(|e| MessageValidationError::StoreError(e))?]
            }
            MessageType::ReactionAdd | MessageType::ReactionRemove => vec![self
                .stores
                .reaction_store
                .merge(msg, txn_batch, &ctx)
                .map_err(|e| MessageValidationError::StoreError(e))?],
            MessageType::UserDataAdd => vec![self
                .stores
                .user_data_store
                .merge(msg, txn_batch, &ctx)
                .map_err(|e| MessageValidationError::StoreError(e))?],
            MessageType::VerificationAddEthAddress | MessageType::VerificationRemove => vec![self
                .stores
                .verification_store
                .merge(msg, txn_batch, &ctx)
                .map_err(|e| MessageValidationError::StoreError(e))?],
            MessageType::UsernameProof => {
                let store = &self.stores.username_proof_store;
                vec![store
                    .merge(msg, txn_batch, &ctx)
                    .map_err(|e| MessageValidationError::StoreError(e))?]
            }
            MessageType::LendStorage => {
                let store = &self.stores.storage_lend_store;
                StorageLendStore::merge(store, msg, txn_batch, &ctx)
                    .map_err(|e| MessageValidationError::StoreError(e))?
            }
            MessageType::KeyAdd if gasless_enabled => {
                // ShardEngine reaches `merge_message` for KEY_ADD only via
                // `handle_block_event` (BlockEvent replay) — KEY_ADD always routes to
                // shard 0, so a non-shard-0 ShardEngine never admits one as a user
                // message. Pass `is_replay = true` so `merge_key_add` skips the
                // request_fid IdRegister lookup that's redundant here (shard 0 already
                // validated it) and impossible to honour when request_fid lives on a
                // different user shard than this one.
                vec![crate::storage::store::account::merge_key_add(
                    &self.db,
                    &self.stores.onchain_event_store,
                    msg,
                    txn_batch,
                    true,
                )?]
            }
            MessageType::KeyRemove if gasless_enabled => {
                vec![crate::storage::store::account::merge_key_remove(
                    &self.db,
                    &self.stores.onchain_event_store,
                    msg,
                    txn_batch,
                    allow_used_up_nonce,
                )?]
            }
            MessageType::ChannelUpdate if channel_messages_enabled => {
                vec![ChannelUpdateStore::merge(
                    &self.stores.channel_update_store,
                    msg,
                    txn_batch,
                    DerivedIndexGate::when_channel_messages_enabled(channel_messages_enabled),
                )?]
            }
            MessageType::ChannelMember if channel_messages_enabled => {
                vec![ChannelMemberStore::merge(
                    &self.stores.channel_member_store,
                    msg,
                    txn_batch,
                    DerivedIndexGate::when_channel_messages_enabled(channel_messages_enabled),
                )?]
            }
            MessageType::ChannelPin if channel_messages_enabled => vec![ChannelPinStore::merge(
                &self.stores.channel_pin_store,
                msg,
                txn_batch,
                DerivedIndexGate::when_channel_messages_enabled(channel_messages_enabled),
            )?],
            MessageType::ChannelModerate if channel_messages_enabled => {
                vec![ChannelModerateStore::merge(
                    &self.stores.channel_moderate_store,
                    msg,
                    txn_batch,
                    DerivedIndexGate::when_channel_messages_enabled(channel_messages_enabled),
                )?]
            }
            unhandled_type => {
                return Err(MessageValidationError::InvalidMessageType(
                    unhandled_type as i32,
                ));
            }
        };
        let elapsed = now.elapsed();
        self.metrics
            .time_with_shard("merge_message_time_us", elapsed.as_micros() as u64);
        Ok(event)
    }

    fn merge_replayed_verification(
        &self,
        message: &proto::Message,
        txn_batch: &mut RocksDbTransactionBatch,
    ) -> Result<Vec<proto::HubEvent>, MessageValidationError> {
        // With the shard-0 admission timestamp floor, force override differs from plain LWW only
        // for post-activation messages whose embedded timestamps disagree with shard-0 consensus
        // order due to bounded backdating. Pre-activation rows always lose to floored shard-0
        // messages under either rule.
        //
        // The context is derived from the message's own embedded timestamp, exactly as
        // `merge_message` does, so a replayed verification resolves the same version here as it
        // would on the shard that admitted it. Verifications carry no follow index today; the
        // context is threaded so that stays true by construction rather than by omission.
        let ctx = MergeContext {
            version: EngineVersion::version_for(
                &FarcasterTime::new(message.data.as_ref().map_or(0, |data| data.timestamp) as u64),
                self.network,
            ),
        };
        Ok(vec![self
            .stores
            .verification_store
            .merge_force_override(message, txn_batch, &ctx)
            .map_err(MessageValidationError::StoreError)?])
    }

    fn prune_messages(
        &mut self,
        fid: u64,
        msg_type: MessageType,
        txn_batch: &mut RocksDbTransactionBatch,
        version: &EngineVersion,
        limit: SweepLimit,
    ) -> Result<Vec<HubEvent>, EngineError> {
        let (current_count, max_count) = self
            .stores
            .get_usage(fid, msg_type, txn_batch)
            .map_err(|_| EngineError::UsageCountError)?;

        let events = match msg_type {
            MessageType::CastAdd | MessageType::CastRemove => self
                .stores
                .cast_store
                .prune_messages_limited(fid, current_count, max_count, txn_batch, limit)
                .map_err(|e| EngineError::StoreError(e)),
            MessageType::LinkAdd | MessageType::LinkRemove | MessageType::LinkCompactState => self
                .stores
                .link_store
                .prune_messages_limited(fid, current_count, max_count, txn_batch, limit)
                .map_err(|e| EngineError::StoreError(e)),
            MessageType::ReactionAdd | MessageType::ReactionRemove => self
                .stores
                .reaction_store
                .prune_messages_limited(fid, current_count, max_count, txn_batch, limit)
                .map_err(|e| EngineError::StoreError(e)),
            MessageType::UserDataAdd => self
                .stores
                .user_data_store
                .prune_messages_limited(fid, current_count, max_count, txn_batch, limit)
                .map_err(|e| EngineError::StoreError(e)),
            MessageType::VerificationAddEthAddress | MessageType::VerificationRemove => self
                .stores
                .verification_store
                .prune_messages_limited(fid, current_count, max_count, txn_batch, limit)
                .map_err(|e| EngineError::StoreError(e)),
            MessageType::UsernameProof => {
                // Usernameproof pruning was missing before this version
                if version.is_enabled(ProtocolFeature::EnsValidation) {
                    let store = &self.stores.username_proof_store;
                    store
                        .prune_messages_limited(fid, current_count, max_count, txn_batch, limit)
                        .map_err(|e| EngineError::StoreError(e))
                } else {
                    Ok(Some(vec![]))
                }
            }
            MessageType::LendStorage => {
                // Pruning not supported for storage lend messages
                Ok(Some(vec![]))
            }
            MessageType::KeyAdd | MessageType::KeyRemove => {
                // Gasless keys are never pruned — they live on shard 0 alongside signer events
                // and must remain available for validation across all shards. Post-NEYN-10580
                // they are not routed to shards 1..N as user messages, but `handle_block_event`
                // replays them onto shard-local DBs, so this arm guards against a future prune
                // path ever being pointed at the replicated records.
                Ok(Some(vec![]))
            }
            unhandled_type => {
                return Err(EngineError::UnsupportedMessageType(unhandled_type));
            }
        }?;

        let Some(events) = events else {
            warn!(
                fid = fid,
                msg_type = msg_type.into_u8(),
                current_count,
                max_count,
                ?limit,
                "Skipped prune sweep that would exceed the block's event id space"
            );
            self.metrics
                .count("prune.skipped_over_event_budget", 1, vec![]);
            return Ok(vec![]);
        };

        if let SweepLimit::AtMost(max_events) = limit {
            let over_cap = current_count.saturating_sub(max_count);
            if events.len() as u32 == max_events && over_cap > max_events {
                info!(
                    fid = fid,
                    msg_type = msg_type.into_u8(),
                    pruned = max_events,
                    over_cap,
                    "Prune sweep reached the block's prune budget; the rest is left for later"
                );
                self.metrics.count("prune.truncated_sweeps", 1, vec![]);
            }
        }

        if !events.is_empty() {
            info!(
                fid = fid,
                msg_type = msg_type.into_u8(),
                count = events.len(),
                "Pruned messages"
            );
        }
        Ok(events)
    }

    fn update_trie(
        &mut self,
        ctx: &merkle_trie::Context,
        event: &proto::HubEvent,
        txn_batch: &mut RocksDbTransactionBatch,
    ) -> Result<(), EngineError> {
        let now = std::time::Instant::now();

        self.stores
            .trie
            .update_for_event(ctx, &self.db, event, txn_batch)?;

        let elapsed = now.elapsed();
        self.metrics
            .time_with_shard("update_trie_time_us", elapsed.as_micros() as u64);
        Ok(())
    }

    pub(crate) fn validate_user_message(
        &self,
        message: &proto::Message,
        timestamp: &FarcasterTime,
        version: EngineVersion,
        txn_batch: &mut RocksDbTransactionBatch,
    ) -> Result<(), MessageValidationError> {
        let now = std::time::Instant::now();

        // Read-view of the transaction batch. When `DependentMessagesInBulkSubmit` is enabled,
        // validation reads see the caller's in-flight writes (needed for bulk submits where
        // later messages depend on earlier ones). When disabled, reads are isolated against an
        // empty throwaway batch. Writes — specifically the gasless-key `last_used_at` bump
        // below — always land on the real `txn_batch` regardless of this flag: write
        // persistence follows txn commit, not read visibility.
        let empty_txn = RocksDbTransactionBatch::new();
        let read_txn: &RocksDbTransactionBatch =
            if version.is_enabled(ProtocolFeature::DependentMessagesInBulkSubmit) {
                &*txn_batch
            } else {
                &empty_txn
            };

        // Ensure message data is present
        let message_data = message
            .data
            .as_ref()
            .ok_or(MessageValidationError::NoMessageData)?;

        let is_pro_user = self
            .stores
            .is_pro_user(message.fid(), timestamp)
            .map_err(|err| HubError::internal_db_error(&err.to_string()))?;
        validations::message::validate_message(
            message,
            self.network,
            is_pro_user,
            timestamp,
            version,
        )?;

        // 1. Check that the user has a custody address
        // If not in the temp cache, fall back to the DB
        self.stores
            .onchain_event_store
            .get_id_register_event_by_fid(message_data.fid, Some(read_txn))
            .map_err(|_| MessageValidationError::MissingFid)?
            .ok_or(MessageValidationError::MissingFid)?;

        // 2. Check that the user has a valid signer.
        //
        // KEY_ADD / KEY_REMOVE are special: they authenticate via a custody EIP-712 signature
        // (and, for self-revocation KEY_REMOVE, via the Ed25519 key being revoked signing
        // itself). The outer `message.signer` on these messages is the Ed25519 key being
        // added or removed — by definition either not yet in the signer store (KEY_ADD) or
        // about to leave it (KEY_REMOVE). Their real authentication happens in the merge
        // path (see `merge_key_add` / `merge_key_remove`), so skip the active-signer check
        // here. This bypass also subsumes the self-revocation `KEY_REMOVE` scope carve-out:
        // `KEY_REMOVE` is explicitly rejected as a scope value (see
        // `validations::key::validate_key_add_scopes`), so a gasless key signing a
        // `KEY_REMOVE` would always fail a scope check — the bypass keeps self-revocation
        // viable for a compromised scoped key.
        let msg_type = MessageType::try_from(message_data.r#type).unwrap_or(MessageType::None);
        let mut gasless_ttl_for_bump: Option<u32> = None;
        let is_key_message = msg_type == MessageType::KeyAdd || msg_type == MessageType::KeyRemove;
        if is_key_message && !version.is_enabled(ProtocolFeature::GaslessSigners) {
            return Err(MessageValidationError::InvalidMessageType(
                message_data.r#type,
            ));
        }
        if !is_key_message {
            let active_key = crate::storage::store::account::get_active_key(
                &self.stores.onchain_event_store,
                &self.stores.db,
                read_txn,
                message_data.fid,
                &message.signer,
            )
            .map_err(|_| MessageValidationError::MissingSigner)?
            .ok_or(MessageValidationError::MissingSigner)?;

            // On-chain signers are grandfathered (scope-free). Gasless signers must have
            // `msg_type` in their declared scope bitmask — O(1) bitwise AND.
            if !active_key.admits(msg_type) {
                return Err(MessageValidationError::GaslessKeyOutOfScope {
                    msg_type: message_data.r#type,
                });
            }

            // Capture the gasless ttl for the sliding-expiry bump that runs after all
            // read-side validation has completed (see step 3 below).
            if let crate::storage::store::account::ActiveKey::Gasless { ttl_seconds, .. } =
                active_key
            {
                // KEY_ADD validation rejects `ttl == 0` for gasless keys
                // (`validate_key_add_body`), so any Gasless variant here has ttl > 0. The
                // explicit guard is defense in depth.
                if ttl_seconds > 0 {
                    gasless_ttl_for_bump = Some(ttl_seconds);
                }
            }
        }

        // Don't allow storage lends to be merged directly without going through shard 0
        if message_data.r#type() == MessageType::LendStorage {
            return Err(MessageValidationError::InvalidMessageType(
                message_data.r#type,
            ));
        }

        // Verifications ordered at V25 and later must enter through shard 0 so quota,
        // consensus ordering, and fan-out all observe the same write. Historical blocks keep
        // their block-derived pre-V25 version, and BlockEvent/replicator replay bypasses this
        // admission function entirely.
        if version.is_enabled(ProtocolFeature::VerificationsOnShardZero)
            && matches!(
                message_data.r#type(),
                MessageType::VerificationAddEthAddress | MessageType::VerificationRemove
            )
        {
            return Err(MessageValidationError::InvalidMessageType(
                message_data.r#type,
            ));
        }

        // Channel state is admitted only on shard 0. Data-shard replica stores are writable solely
        // through gated BlockEvent replay or state-root-verified replication; direct admission
        // remains rejected so every replica merge inherits shard-0 authority and cap provenance.
        if matches!(
            message_data.r#type(),
            MessageType::ChannelUpdate
                | MessageType::ChannelMember
                | MessageType::ChannelPin
                | MessageType::ChannelModerate
        ) {
            return Err(MessageValidationError::InvalidMessageType(
                message_data.r#type,
            ));
        }

        // State-dependent verifications:
        match &message_data.body {
            Some(proto::message_data::Body::UserDataBody(user_data)) => {
                if user_data.r#type == proto::UserDataType::Username as i32 {
                    self.validate_username(message_data.fid, &user_data.value, read_txn)?;
                }
                if user_data.r#type == proto::UserDataType::UserDataPrimaryAddressEthereum as i32 {
                    self.validate_ethereum_address_ownership(
                        message_data.fid,
                        &user_data.value,
                        read_txn,
                    )?;
                }
                if user_data.r#type == proto::UserDataType::UserDataPrimaryAddressSolana as i32 {
                    self.validate_solana_address_ownership(
                        message_data.fid,
                        &user_data.value,
                        read_txn,
                    )?;
                }
            }
            _ => {}
        }

        // 3. Sliding-TTL enforcement for gasless keys (NEYN-10576).
        //
        // Read the stored `last_used_at`, reject if `stored + ttl < current_block_timestamp`,
        // else bump `last_used_at = message_data.timestamp`. A missing entry is a contract
        // violation — `merge_key_add` initializes it on every KEY_ADD — and surfaces as an
        // `internal_error` HubError rather than a user-facing rejection.
        //
        // `message_data.timestamp` is a `u32` (farcaster-epoch seconds, the wire format),
        // and the store widens it to `u64` internally for the comparison. The block clock
        // (`timestamp.to_u64()`) is already farcaster-epoch `u64` — matches the store's
        // `current_block_timestamp: u64` parameter with no cast.
        if let Some(ttl) = gasless_ttl_for_bump {
            let current_block_timestamp = timestamp.to_u64();
            crate::storage::store::account::check_and_bump_last_used_at(
                &self.stores.db,
                txn_batch,
                message_data.fid,
                &message.signer,
                ttl,
                message_data.timestamp,
                current_block_timestamp,
            )?;
        }

        let elapsed = now.elapsed();
        self.metrics
            .time_with_shard("validate_user_message_time_us", elapsed.as_micros() as u64);
        Ok(())
    }

    fn get_username_proof(
        &self,
        name: String,
        txn: &RocksDbTransactionBatch,
    ) -> Result<Option<UserNameProof>, MessageValidationError> {
        // TODO(aditi): The fnames proofs should live in the username proof store.
        if name.ends_with(".eth") {
            let version = EngineVersion::current(self.network);
            let batch_txn = if version.is_enabled(ProtocolFeature::DependentMessagesInBulkSubmit) {
                txn
            } else {
                &RocksDbTransactionBatch::new()
            };
            let proof_message = UsernameProofStore::get_username_proof(
                &self.stores.username_proof_store,
                &name.as_bytes().to_vec(),
                batch_txn,
            )
            .map_err(|e| MessageValidationError::StoreError(e))?;
            match proof_message {
                Some(message) => match message.data {
                    None => Ok(None),
                    Some(message_data) => match message_data.body {
                        Some(body) => match body {
                            proto::message_data::Body::UsernameProofBody(user_name_proof) => {
                                Ok(Some(user_name_proof))
                            }
                            _ => Ok(None),
                        },
                        None => Ok(None),
                    },
                },
                None => Ok(None),
            }
        } else {
            UserDataStore::get_username_proof(&self.stores.user_data_store, txn, name.as_bytes())
                .map_err(|e| MessageValidationError::StoreError(e))
        }
    }

    fn validate_ethereum_address_ownership(
        &self,
        fid: u64,
        address: &str,
        txn_batch: &RocksDbTransactionBatch,
    ) -> Result<(), MessageValidationError> {
        if address.is_empty() {
            return Ok(());
        }
        // Decode Ethereum address into bytes
        let address_instance: Address = Address::from_hex(address)
            .map_err(|_| MessageValidationError::InvalidEthereumAddress)?;
        self.verify_fid_owns_address(
            fid,
            Protocol::Ethereum,
            address_instance.as_ref(),
            txn_batch,
        )?;
        Ok(())
    }

    fn validate_solana_address_ownership(
        &self,
        fid: u64,
        address: &str,
        txn_batch: &RocksDbTransactionBatch,
    ) -> Result<(), MessageValidationError> {
        if address.is_empty() {
            return Ok(());
        }
        // Decode Solana address from base58 to bytes
        let address_bytes = bs58::decode(address)
            .into_vec()
            .map_err(|_| MessageValidationError::InvalidSolanaAddress)?;
        if address_bytes.len() != 32 {
            return Err(MessageValidationError::InvalidSolanaAddress);
        }
        self.verify_fid_owns_address(fid, Protocol::Solana, &address_bytes, txn_batch)?;
        Ok(())
    }

    fn validate_username(
        &self,
        fid: u64,
        name: &str,
        txn: &RocksDbTransactionBatch,
    ) -> Result<(), MessageValidationError> {
        if name.is_empty() {
            // Setting an empty username is allowed, no need to validate the proof
            return Ok(());
        }
        let name = name.to_string();
        // TODO: validate fname string

        let proof = self.get_username_proof(name.clone(), txn)?;
        match proof {
            Some(proof) => {
                if proof.fid != fid {
                    return Err(MessageValidationError::MissingFname);
                }

                if name.ends_with(".eth") {
                    // TODO: Validate ens names
                } else {
                }
            }
            None => {
                return Err(MessageValidationError::MissingFname);
            }
        }
        Ok(())
    }

    /// Replays `shard_chunk`'s transactions against the current state and checks they produce
    /// the header's `shard_root`, without committing. On success the replay is cached, so a
    /// following `commit_shard_chunk` of the same chunk applies it without replaying again.
    /// Whether the chunk's header carries the `transactions_root` its transactions require.
    pub fn transactions_root_matches(&self, shard_chunk: &ShardChunk) -> bool {
        let Some(header) = shard_chunk.header.as_ref() else {
            return false;
        };
        let version = self.version_for(&FarcasterTime::new(header.timestamp));
        header.transactions_root == expected_transactions_root(&shard_chunk.transactions, version)
    }

    pub fn validate_shard_chunk(&mut self, shard_chunk: &ShardChunk) -> bool {
        let Some(header) = shard_chunk.header.as_ref() else {
            return false;
        };
        let Some(height) = header.height else {
            return false;
        };
        if !self.transactions_root_matches(shard_chunk) {
            error!(
                shard = height.shard_index,
                height = height.block_number,
                "Shard chunk transactions do not match its header"
            );
            return false;
        }
        let timestamp = FarcasterTime::new(header.timestamp);
        // TODO(aditi): Something seems wrong here. The proposer shouldn't need to provide [events] and [max_block_event_seqnum] becuase those are derived from [transactions]. We probably need a different type for this. We're providing empty values here because the engine needs to compute them.
        let state = ShardStateChange {
            shard_id: height.shard_index,
            version: self.version_for(&timestamp),
            timestamp,
            new_state_root: header.shard_root.clone(),
            transactions: shard_chunk.transactions.clone(),
            events: vec![],
            max_block_event_seqnum: 0,
        };
        self.validate_state_change(&state, height)
    }

    pub fn validate_state_change(
        &mut self,
        shard_state_change: &ShardStateChange,
        height: Height,
    ) -> bool {
        let mut txn = RocksDbTransactionBatch::new();

        let now = std::time::Instant::now();
        let transactions = &shard_state_change.transactions;
        let shard_root = &shard_state_change.new_state_root;
        // We ignore the events here, we don't know what they are yet. If state roots match, the events should match

        let mut result = true;

        let count_fn = self.metrics.make_count_fn();
        let count_callback = move |read_count: (u64, u64)| {
            count_fn("trie.db_get_count.total", read_count.0, vec![]);
            count_fn("trie.db_get_count.for_validate", read_count.0, vec![]);
            count_fn("trie.mem_get_count.total", read_count.1, vec![]);
            count_fn("trie.mem_get_count.for_validate", read_count.1, vec![]);
        };

        self.stores
            .event_handler
            .set_current_height(height.block_number);

        let proposal_result = self.replay_proposal(
            &merkle_trie::Context::with_callback(count_callback),
            &mut txn,
            transactions,
            shard_root,
            ProposalSource::Validate,
            shard_state_change.version,
            &shard_state_change.timestamp,
        );

        match proposal_result {
            Err(err) => {
                error!("State change validation failed: {}", err);
                result = false;
            }
            Ok((events, max_block_event_seqnum)) => {
                let block_events_hash =
                    Self::compute_block_events_hash(&shard_state_change.transactions);
                let transactions_hash = shard_transactions_hash(&shard_state_change.transactions);

                self.pending_txn = Some(CachedTransaction {
                    shard_root: shard_root.clone(),
                    txn,
                    events,
                    max_block_event_seqnum,
                    block_events_hash,
                    transactions_hash,
                });
            }
        }

        self.stores.trie.reload(&self.db).unwrap();
        let elapsed = now.elapsed();
        self.metrics
            .time_with_shard("validate_time", elapsed.as_millis() as u64);

        if result {
            self.metrics.count("validate.true", 1, vec![]);
            self.metrics.count("validate.false", 0, vec![]);
        } else {
            self.metrics.count("validate.false", 1, vec![]);
            self.metrics.count("validate.true", 0, vec![]);
        }

        result
    }

    fn compute_event_counts_by_type(events: &Vec<HubEvent>) -> HashMap<i32, u64> {
        let mut counts_by_type = HashMap::new();
        for event in events {
            let count = counts_by_type.get(&event.r#type).unwrap_or(&0);
            counts_by_type.insert(event.r#type, count + 1);
        }
        counts_by_type
    }
    pub async fn commit_and_emit_events(
        &mut self,
        shard_chunk: &ShardChunk,
        mut events: Vec<HubEvent>,
        max_block_event_seqnum: u64,
        mut txn: RocksDbTransactionBatch,
    ) {
        let header = shard_chunk.header.as_ref().unwrap();
        let height = header.height.as_ref().unwrap();
        let mut event_counts_by_type = Self::compute_event_counts_by_type(&events);
        event_counts_by_type.insert(HubEventType::BlockConfirmed as i32, 1);
        let mut block_confirmed = HubEvent::new_event(
            proto::HubEventType::BlockConfirmed,
            proto::hub_event::Body::BlockConfirmedBody(proto::BlockConfirmedBody {
                block_number: height.block_number,
                shard_index: height.shard_index,
                timestamp: header.timestamp,
                block_hash: shard_chunk.hash.clone(),
                total_events: (events.len() + 1) as u64, // +1 for BLOCK_CONFIRMED itself
                event_counts_by_type,
                max_block_event_seqnum,
            }),
        );
        let _block_confirmed_id = self
            .stores
            .event_handler
            .commit_transaction(&mut txn, &mut block_confirmed)
            .unwrap();
        events.insert(0, block_confirmed);

        self.metrics
            .gauge("block_event_seqnum", max_block_event_seqnum);
        // Per-block HubEvent total (BlockConfirmed already inserted above, so this is
        // the full count). The block-scoped id sequence caps at 2^SEQUENCE_BITS
        // (16384); watching this gauge's headroom against that ceiling is the early
        // warning for aggregate hint fan-out before it trips the id generator.
        self.metrics
            .gauge("block_hub_event_total", events.len() as u64);

        _ = self.emit_commit_metrics(&shard_chunk, &events);

        let now = std::time::Instant::now();
        self.db.commit(txn).unwrap();
        for mut event in events {
            event.timestamp = header.timestamp;
            let _ = self.senders.events_tx.send(event);
        }
        self.stores.trie.reload(&self.db).unwrap();

        match self.stores.shard_store.put_shard_chunk(shard_chunk) {
            Err(err) => {
                error!("Unable to write shard chunk to store {}", err)
            }
            Ok(()) => {}
        }
        let elapsed = now.elapsed();
        self.metrics
            .time_with_shard("commit_time", elapsed.as_millis() as u64);
        self.post_commit(shard_chunk.header.as_ref().unwrap().clone())
            .await;
    }

    fn emit_commit_metrics(
        &mut self,
        shard_chunk: &&ShardChunk,
        events: &Vec<HubEvent>,
    ) -> Result<(), EngineError> {
        self.metrics.count("commit.invoked", 1, vec![]);

        let block_number = &shard_chunk
            .header
            .as_ref()
            .unwrap()
            .height
            .unwrap()
            .block_number;

        self.metrics.gauge("block_height", *block_number);
        let block_timestamp = shard_chunk.header.as_ref().unwrap().timestamp;
        self.metrics.gauge(
            "block_delay_seconds",
            FarcasterTime::current().to_u64() - block_timestamp,
        );

        let trie_size = self.stores.trie.items()?;
        self.metrics.gauge("trie.num_items", trie_size as u64);

        self.metrics
            .publish_transaction_counts(&shard_chunk.transactions, ProposalSource::Commit);

        for event in events {
            self.metrics.count(
                "commit.emitted_event",
                1,
                vec![("event_type", &event.r#type.to_string())],
            );
            if event.r#type() == HubEventType::MergeMessage {
                match &event.body {
                    Some(hub_event::Body::MergeMessageBody(body)) => {
                        if let Some(message) = &body.message {
                            let mut tags =
                                vec![("message_type", (message.msg_type() as i32).to_string())];

                            // Try to get the request_fid from the signer metadata
                            if let Ok(Some(signer_event)) = self
                                .stores
                                .onchain_event_store
                                .get_active_signer(message.fid(), message.signer.clone(), None)
                            {
                                if let Some(proto::on_chain_event::Body::SignerEventBody(
                                    signer_body,
                                )) = &signer_event.body
                                {
                                    if let Some(request_fid) =
                                        onchain_events::get_request_fid_from_signer_event(
                                            &signer_body,
                                        )
                                    {
                                        let signer_name =
                                            onchain_events::map_signer_fid_to_name(request_fid);
                                        tags.push(("signer_app", signer_name.to_string()));
                                    }
                                }
                            }

                            self.metrics.count(
                                "commit.merged_message",
                                1,
                                tags.iter().map(|(k, v)| (*k, v.as_str())).collect(),
                            )
                        }
                    }
                    _ => {}
                }
            }
        }

        Ok(())
    }

    async fn post_commit(&mut self, header: proto::ShardHeader) {
        match &mut self.post_commit_tx {
            None => return,
            Some(tx) => {
                let now = std::time::Instant::now();

                // Attempt to send the post commit message and wait for a response,
                // but don't block indefinitely in case the receiver is not ready, unavailable,
                // or too slow.

                let (oneshot_tx, oneshot_rx) = oneshot::channel();
                let send_future = tx.send(PostCommitMessage {
                    shard_id: self.shard_id,
                    header: header,
                    channel: oneshot_tx,
                });

                if let Err(err) =
                    tokio::time::timeout(Duration::from_millis(200), send_future).await
                {
                    error!("Post commit hook send failed: {}", err);
                    return;
                }

                // Attempt to wait for the receiver to process the message, but don't block
                // indefinitely in case the receiver is not ready or available.
                match tokio::time::timeout(Duration::from_millis(200), oneshot_rx).await {
                    Ok(Ok(_)) => {} // success
                    Ok(Err(err)) => error!("Post commit hook failed: {}", err),
                    Err(err) => error!("Post commit hook receive failed: {}", err),
                }

                let elapsed = now.elapsed();
                self.metrics
                    .time_with_shard("post_commit_time", elapsed.as_millis() as u64);
            }
        }
    }

    fn compute_block_events_hash(transactions: &[Transaction]) -> Vec<u8> {
        let block_events: Vec<_> = transactions
            .iter()
            .flat_map(|txn| &txn.system_messages)
            .filter_map(|msg| msg.block_event.as_ref())
            .collect();

        if block_events.is_empty() {
            vec![]
        } else {
            let mut events_hasher = blake3::Hasher::new();
            for event in block_events.iter() {
                events_hasher.update(&event.hash);
            }
            events_hasher.finalize().as_bytes().to_vec()
        }
    }

    fn is_cached_txn_valid(
        &self,
        cached_txn: &CachedTransaction,
        shard_root: &[u8],
        transactions: &[Transaction],
    ) -> bool {
        // Check if shard roots match
        if &cached_txn.shard_root != shard_root {
            error!(
                shard_id = self.shard_id,
                cached_shard_root = hex::encode(&cached_txn.shard_root),
                commit_shard_root = hex::encode(shard_root),
                "Cached shard root mismatch"
            );
            self.metrics.count(
                "commit.cache_miss",
                1,
                vec![("reason", "shard_root_mismatch")],
            );
            return false;
        }

        // TODO(aditi): Ideally we would handle this by putting max block event seqnum in the block header but this requires a protocol upgrade.
        // Compute block events hash from transactions and compare with cached hash
        let computed_hash = Self::compute_block_events_hash(transactions);
        if computed_hash != cached_txn.block_events_hash {
            error!(
                shard_id = self.shard_id,
                cached_block_events_hash = hex::encode(&cached_txn.block_events_hash),
                computed_block_events_hash = hex::encode(&computed_hash),
                "Cached block events hash mismatch"
            );
            self.metrics.count(
                "commit.cache_miss",
                1,
                vec![("reason", "block_events_hash_mismatch")],
            );
            return false;
        }

        // Reuse the cached txn only for the exact transactions it was built from.
        let computed_hash = shard_transactions_hash(transactions);
        if computed_hash != cached_txn.transactions_hash {
            error!(
                shard_id = self.shard_id,
                cached_transactions_hash = hex::encode(&cached_txn.transactions_hash),
                computed_transactions_hash = hex::encode(&computed_hash),
                "Cached transactions hash mismatch"
            );
            self.metrics.count(
                "commit.cache_miss",
                1,
                vec![("reason", "transactions_hash_mismatch")],
            );
            return false;
        }

        true
    }

    pub async fn commit_shard_chunk(&mut self, shard_chunk: &ShardChunk) {
        let mut txn = RocksDbTransactionBatch::new();

        let shard_root = &shard_chunk.header.as_ref().unwrap().shard_root;
        let transactions = &shard_chunk.transactions;

        let mut applied_cached_txn = false;
        if let Some(cached_txn) = self.pending_txn.clone() {
            if self.is_cached_txn_valid(&cached_txn, shard_root, transactions) {
                applied_cached_txn = true;
                self.metrics.count("commit.cache_hit", 1, vec![]);
                self.commit_and_emit_events(
                    shard_chunk,
                    cached_txn.events,
                    cached_txn.max_block_event_seqnum,
                    cached_txn.txn,
                )
                .await;
            }
        } else {
            // is_cached_txn_valid emits its own miss metric when pending_txn
            // exists but doesn't match. This branch covers the other case:
            // there was never a prevalidated proposal for this value on this
            // node (e.g. this node wasn't the proposer and didn't see the
            // propose round that decided).
            self.metrics
                .count("commit.cache_miss", 1, vec![("reason", "no_pending_txn")]);
        }

        if !applied_cached_txn {
            if !self.is_read_only() {
                warn!(
                    shard_id = self.shard_id,
                    shard_root = hex::encode(shard_root),
                    "No valid cached transaction to apply. Replaying proposal"
                );
            }
            let header = &shard_chunk.header.as_ref().unwrap();
            let block_number = header.height.unwrap().block_number;
            self.stores.event_handler.set_current_height(block_number);
            let version = self.version_for(&FarcasterTime::new(header.timestamp));

            let count_fn = self.metrics.make_count_fn();
            let count_callback = move |read_count: (u64, u64)| {
                count_fn("trie.db_get_count.total", read_count.0, vec![]);
                count_fn("trie.db_get_count.for_commit", read_count.0, vec![]);
                count_fn("trie.mem_get_count.total", read_count.1, vec![]);
                count_fn("trie.mem_get_count.for_commit", read_count.1, vec![]);
            };
            let trie_ctx = &merkle_trie::Context::with_callback(count_callback);

            match self.replay_proposal(
                trie_ctx,
                &mut txn,
                transactions,
                shard_root,
                ProposalSource::Commit,
                version,
                &FarcasterTime::new(header.timestamp),
            ) {
                Err(err) => {
                    error!("State change commit failed: {}", err);
                    panic!("State change commit failed: {}", err);
                }
                Ok((events, max_block_event_seqnum)) => {
                    self.commit_and_emit_events(shard_chunk, events, max_block_event_seqnum, txn)
                        .await;
                }
            }
        }
    }

    pub fn simulate_message(
        &mut self,
        message: &proto::Message,
    ) -> Result<(), MessageValidationError> {
        let mut txn = RocksDbTransactionBatch::new();
        let snapchain_txn = Transaction {
            fid: message.fid() as u64,
            account_root: vec![],
            system_messages: vec![],
            user_messages: vec![message.clone()],
        };
        let version = self.version_for(&FarcasterTime::current());
        let max_block_event_seqnum = self.stores.block_event_store.max_seqnum().unwrap_or(0);
        let result = self.replay_snapchain_txn(
            &merkle_trie::Context::new(),
            &snapchain_txn,
            &mut txn,
            ProposalSource::Simulate,
            version,
            &FarcasterTime::current(),
            max_block_event_seqnum,
            BlockEventUsage::default(),
        );

        match result {
            Ok((_, _, errors, _)) => {
                self.stores.trie.reload(&self.db).map_err(|e| {
                    MessageValidationError::StoreError(HubError::invalid_internal_state(
                        &*e.to_string(),
                    ))
                })?;
                if !errors.is_empty() {
                    return Err(errors[0].clone());
                } else {
                    Ok(())
                }
            }
            Err(err) => {
                error!("Error simulating message: {:?}", err);
                Err(MessageValidationError::StoreError(
                    HubError::invalid_internal_state(&*err.to_string()),
                ))
            }
        }
    }

    pub fn simulate_bulk_messages(
        &mut self,
        messages: &[proto::Message],
    ) -> Vec<Result<(), MessageValidationError>> {
        use std::collections::HashMap;

        let mut txn_batch = RocksDbTransactionBatch::new();
        let trie_ctx = merkle_trie::Context::new();
        let version = self.version_for(&FarcasterTime::current());
        let timestamp = FarcasterTime::current();

        // Group messages by FID and track their original positions
        let mut messages_by_fid: HashMap<u64, Vec<(usize, &proto::Message)>> = HashMap::new();
        for (index, message) in messages.iter().enumerate() {
            let fid = message.fid() as u64;
            messages_by_fid
                .entry(fid)
                .or_insert_with(Vec::new)
                .push((index, message));
        }

        // Initialize results vector with placeholder values
        let mut results: Vec<Result<(), MessageValidationError>> = vec![Ok(()); messages.len()];
        let mut max_block_event_seqnum = self.stores.block_event_store.max_seqnum().unwrap_or(0);

        // Process each FID group
        for (fid, fid_messages) in messages_by_fid {
            // Create a single transaction for all messages from this FID
            let user_messages: Vec<proto::Message> =
                fid_messages.iter().map(|(_, msg)| (*msg).clone()).collect();
            let snapchain_txn = Transaction {
                fid,
                account_root: vec![], // Not used for simulation
                system_messages: vec![],
                user_messages,
            };

            // Process the transaction for this FID
            match self.replay_snapchain_txn(
                &trie_ctx,
                &snapchain_txn,
                &mut txn_batch,
                ProposalSource::Simulate,
                version,
                &timestamp,
                max_block_event_seqnum,
                BlockEventUsage::default(),
            ) {
                Ok((_, _, validation_errors, latest_block_event_seqnum)) => {
                    // If there are any validation errors, assign them to the results
                    if !validation_errors.is_empty() {
                        let error = validation_errors[0].clone();
                        for (original_index, _) in fid_messages {
                            results[original_index] = Err(error.clone());
                        }
                    }
                    max_block_event_seqnum = latest_block_event_seqnum;
                }
                Err(err) => {
                    // If replay_snapchain_txn fails, all messages for this FID fail
                    let error = MessageValidationError::StoreError(
                        HubError::invalid_internal_state(&*err.to_string()),
                    );
                    for (original_index, _) in fid_messages {
                        results[original_index] = Err(error.clone());
                    }
                }
            }
        }

        // The simulation was successful. We must now discard all in-memory changes
        // to the trie and the transaction batch, as we are not committing state here.
        match self.stores.trie.reload(&self.db) {
            Ok(()) => results,
            Err(e) => {
                let trie_error = MessageValidationError::StoreError(
                    HubError::invalid_internal_state(&*e.to_string()),
                );
                // If trie reload fails, return the trie error for all messages
                vec![Err(trie_error); messages.len()]
            }
        }
    }

    pub fn trie_key_exists(&mut self, ctx: &merkle_trie::Context, sync_id: &Vec<u8>) -> bool {
        self.stores
            .trie
            .exists(ctx, &self.db, sync_id.as_ref())
            .unwrap_or_else(|err| {
                error!("Error checking if sync id exists: {:?}", err);
                false
            })
    }

    pub fn get_block_event(
        &self,
        seqnum: u64,
    ) -> Result<Option<BlockEvent>, BlockEventStorageError> {
        self.stores
            .block_event_store
            .get_block_event_by_seqnum(seqnum)
    }

    pub fn get_min_height(&self) -> Height {
        match self.stores.shard_store.min_block_number() {
            Ok(block_num) => Height::new(self.shard_id, block_num),
            // In case of no blocks, return height 1
            Err(_) => Height::new(self.shard_id, 1),
        }
    }

    pub fn get_confirmed_height(&self) -> Height {
        match self.stores.shard_store.max_block_number() {
            Ok(block_num) => Height::new(self.shard_id, block_num),
            Err(_) => Height::new(self.shard_id, 0),
        }
    }

    pub fn get_last_shard_chunk(&self) -> Option<ShardChunk> {
        match self.stores.shard_store.get_last_shard_chunk() {
            Ok(shard_chunk) => shard_chunk,
            Err(err) => {
                error!("Unable to obtain last shard chunk {:#?}", err);
                None
            }
        }
    }

    pub fn get_shard_chunk_by_height(&self, height: Height) -> Option<ShardChunk> {
        if self.shard_id != height.shard_index {
            error!(
                shard_id = self.shard_id,
                requested_shard_id = height.shard_index,
                "Requested shard chunk from incorrect shard"
            );
            return None;
        }
        self.stores
            .shard_store
            .get_chunk_by_height(height.block_number)
            .unwrap_or_else(|err| {
                error!("No shard chunk at height {:#?}", err);
                None
            })
    }

    pub fn get_casts_by_fid(&self, fid: u64) -> Result<MessagesPage, HubError> {
        CastStore::get_cast_adds_by_fid(&self.stores.cast_store, fid, &PageOptions::default())
    }

    pub fn get_links_by_fid(&self, fid: u64) -> Result<MessagesPage, HubError> {
        self.stores
            .link_store
            .get_adds_by_fid::<fn(&proto::Message) -> bool>(fid, &PageOptions::default(), None)
    }

    pub fn get_link_compact_state_messages_by_fid(
        &self,
        fid: u64,
    ) -> Result<MessagesPage, HubError> {
        self.stores
            .link_store
            .get_compact_state_messages_by_fid(fid, &PageOptions::default())
    }

    pub fn get_reactions_by_fid(&self, fid: u64) -> Result<MessagesPage, HubError> {
        self.stores
            .reaction_store
            .get_adds_by_fid::<fn(&proto::Message) -> bool>(fid, &PageOptions::default(), None)
    }

    pub fn get_user_data_by_fid(&self, fid: u64) -> Result<MessagesPage, HubError> {
        self.stores
            .user_data_store
            .get_adds_by_fid::<fn(&proto::Message) -> bool>(fid, &PageOptions::default(), None)
    }

    pub fn get_user_data_by_fid_and_type(
        &self,
        fid: u64,
        user_data_type: proto::UserDataType,
    ) -> Result<proto::Message, HubError> {
        UserDataStore::get_user_data_by_fid_and_type(
            &self.stores.user_data_store,
            fid,
            user_data_type,
        )
    }

    /// Verifies that a FID has an active verification for a specific address and protocol.
    ///
    /// This function checks if a user has previously verified ownership of an address by looking for
    /// existing VerificationAddAddress messages in their verification store. It's used to ensure that
    /// users can only set addresses as primary addresses if they have already proven ownership through
    /// the verification process.
    ///
    /// # Note
    /// Only checks for add messages since CRDT rules ensure that verification remove messages
    /// automatically drop the corresponding add messages from the active state.
    pub fn verify_fid_owns_address(
        &self,
        fid: u64,
        protocol: Protocol,
        address: &[u8],
        txn_batch: &RocksDbTransactionBatch,
    ) -> Result<(), MessageValidationError> {
        let page_result = VerificationStore::get_verification_add(
            &self.stores.verification_store,
            fid,
            address,
            Some(txn_batch),
        )
        .map_err(|_| {
            MessageValidationError::StoreError(HubError::invalid_internal_state(
                "Unable to get verifications by fid",
            ))
        })?;
        match page_result {
            Some(message) => {
                let verification = match &message.data.as_ref().unwrap().body.as_ref().unwrap() {
                    Body::VerificationAddAddressBody(body) => body,
                    _ => unreachable!(),
                };

                if verification.protocol == protocol as i32 {
                    Ok(())
                } else {
                    Err(MessageValidationError::AddressNotPartOfVerification)
                }
            }
            None => {
                return Err(MessageValidationError::AddressNotPartOfVerification);
            }
        }
    }

    pub fn get_verifications_by_fid(&self, fid: u64) -> Result<MessagesPage, HubError> {
        self.stores
            .verification_store
            .get_adds_by_fid::<fn(&proto::Message) -> bool>(fid, &PageOptions::default(), None)
    }

    pub fn get_username_proofs_by_fid(&self, fid: u64) -> Result<MessagesPage, HubError> {
        self.stores
            .username_proof_store
            .get_adds_by_fid::<fn(&proto::Message) -> bool>(fid, &PageOptions::default(), None)
    }

    pub fn get_fname_proof(&self, name: &String) -> Result<Option<UserNameProof>, HubError> {
        UserDataStore::get_username_proof(
            &self.stores.user_data_store,
            &mut RocksDbTransactionBatch::new(),
            name.as_bytes(),
        )
    }

    pub fn get_onchain_events(
        &self,
        event_type: OnChainEventType,
        fid: u64,
    ) -> Result<Vec<OnChainEvent>, OnchainEventStorageError> {
        self.stores
            .onchain_event_store
            .get_onchain_events(event_type, Some(fid))
    }

    pub fn trie_num_items(&mut self) -> usize {
        self.stores.trie.items().unwrap()
    }

    fn should_revoke_signer(signer_event: &proto::SignerEventBody, version: EngineVersion) -> bool {
        // When this bug was active, we did not revoke any signers, then we decided to intentionally stop revoking existing messages associated with revoked signers.
        if version.is_enabled(ProtocolFeature::SignerRevokeBug)
            || version.is_enabled(ProtocolFeature::StopRevokingExistingMessages)
        {
            return false;
        }
        signer_event.event_type == proto::SignerEventType::Remove as i32
    }
}

#[cfg(test)]
mod verification_replay_gate_tests {
    use super::{EngineError, MessageValidationError};
    use crate::proto::{FarcasterNetwork, MessageType};
    use crate::storage::db::RocksDbTransactionBatch;
    use crate::storage::store::account::ChannelUpdateStore;
    use crate::storage::store::test_helper::{self, trie_ctx, EngineOptions, FID3_FOR_TEST};
    use crate::utils::factory::{events_factory, messages_factory};
    use crate::{core::util::FarcasterTime, version::version::EngineVersion};

    #[tokio::test]
    async fn pre_feature_verification_block_event_returns_invalid_message_type() {
        let (mut engine, _tmpdir) = test_helper::new_engine_with_options(EngineOptions {
            network: Some(FarcasterNetwork::Mainnet),
            ..Default::default()
        })
        .await;
        let remove = messages_factory::verifications::create_verification_remove(
            FID3_FOR_TEST,
            vec![0x11; 20],
            Some(1),
            None,
        );
        // The factory's block timestamp is zero, which resolves before the feature on mainnet.
        let block_event = events_factory::create_merge_message_event(remove, 1);

        let result = engine.handle_block_event(
            trie_ctx(),
            &block_event,
            &mut RocksDbTransactionBatch::new(),
            crate::version::version::EngineVersion::V19,
        );

        assert!(matches!(
            result,
            Err(EngineError::EngineMessageValidationError(
                MessageValidationError::InvalidMessageType(value)
            )) if value == MessageType::VerificationRemove as i32
        ));
    }

    #[tokio::test]
    async fn channel_replica_merge_requires_gated_replay_provenance() {
        let (mut engine, _tmpdir) = test_helper::new_engine().await;
        test_helper::register_user(
            FID3_FOR_TEST,
            test_helper::default_signer(),
            test_helper::default_custody_address(),
            &mut engine,
        )
        .await;
        let (message_type, body) = messages_factory::channels::all_message_bodies()
            .into_iter()
            .next()
            .unwrap();
        let message = messages_factory::create_message_with_data(
            FID3_FOR_TEST,
            message_type,
            body,
            None,
            None,
        );
        let block_event = events_factory::create_merge_message_event(message.clone(), 1);

        let direct_error = engine
            .validate_user_message(
                &message,
                &FarcasterTime::new(message.data.as_ref().unwrap().timestamp as u64),
                EngineVersion::V25,
                &mut RocksDbTransactionBatch::new(),
            )
            .unwrap_err();
        assert!(matches!(
            direct_error,
            MessageValidationError::InvalidMessageType(value)
                if value == MessageType::ChannelUpdate as i32
        ));

        // The identical message is writable only when wrapped in the shard-0 BlockEvent provenance
        // envelope. Keep the transaction uncommitted and read through it to pin the exact hop.
        let mut replay_txn = RocksDbTransactionBatch::new();
        let result = engine.handle_block_event(
            trie_ctx(),
            &block_event,
            &mut replay_txn,
            EngineVersion::V25,
        );
        assert_eq!(result.unwrap().len(), 1);
        let channel_id = match message.data.unwrap().body.unwrap() {
            crate::proto::message_data::Body::ChannelUpdateBody(body) => body.channel_id,
            _ => unreachable!(),
        };
        assert!(ChannelUpdateStore::get_channel_update(
            &engine.get_stores().channel_update_store,
            &channel_id,
            Some(&replay_txn),
        )
        .unwrap()
        .is_some());
    }

    #[tokio::test]
    async fn s4_pre_v25_channel_block_event_cannot_reach_replica_store() {
        let (mut engine, _tmpdir) = test_helper::new_engine_with_options(EngineOptions {
            network: Some(FarcasterNetwork::Mainnet),
            ..Default::default()
        })
        .await;
        let root_before = engine.trie_root_hash();
        for (message_type, body) in messages_factory::channels::all_message_bodies() {
            let channel_id = match &body {
                crate::proto::message_data::Body::ChannelUpdateBody(body) => {
                    Some(body.channel_id.clone())
                }
                _ => None,
            };
            let message = messages_factory::create_message_with_data(
                FID3_FOR_TEST,
                message_type,
                body,
                None,
                None,
            );
            // Factory BlockEvents carry timestamp zero. The replay gate must use that passed-in
            // consensus timestamp, not the data-shard block version supplied below.
            let block_event = events_factory::create_merge_message_event(message, 1);
            let mut txn = RocksDbTransactionBatch::new();
            let result =
                engine.handle_block_event(trie_ctx(), &block_event, &mut txn, EngineVersion::V25);
            assert!(matches!(
                result,
                Err(EngineError::EngineMessageValidationError(
                    MessageValidationError::InvalidMessageType(value)
                )) if value == message_type as i32
            ));
            if let Some(channel_id) = channel_id {
                assert!(ChannelUpdateStore::get_channel_update(
                    &engine.get_stores().channel_update_store,
                    &channel_id,
                    Some(&txn),
                )
                .unwrap()
                .is_none());
            }
            assert!(txn.batch.is_empty());
        }
        assert_eq!(engine.trie_root_hash(), root_before);
    }
}

#[cfg(test)]
mod prune_arm_tests {
    //! Locks down the `KeyAdd | KeyRemove => Ok(vec![])` arm in `prune_messages` added by
    //! NEYN-10580. These messages live on shard 0 post-routing-change, so direct pruning on
    //! shards 1..N should never happen — but if a future code path ever points pruning at a
    //! replicated gasless-key record, we want it to return empty rather than hit the
    //! `unhandled_type` panic path. This test is the regression rail for that.
    //!
    //! Placed inline (rather than in engine_tests.rs) because `prune_messages` is a private
    //! method on `ShardEngine` and testing it directly avoids inventing a public hook.
    use crate::proto::MessageType;
    use crate::storage::db::RocksDbTransactionBatch;
    use crate::storage::store::test_helper;
    use crate::version::version::EngineVersion;

    #[tokio::test]
    async fn prune_key_add_returns_empty_events() {
        let (mut engine, _tmpdir) = test_helper::new_engine().await;
        let mut txn_batch = RocksDbTransactionBatch::new();
        let version = EngineVersion::latest();

        let result = engine.prune_messages(
            /* fid = */ 1234,
            MessageType::KeyAdd,
            &mut txn_batch,
            &version,
            super::SweepLimit::AtMost(u32::MAX),
        );

        let events = result.expect("KeyAdd prune arm must return Ok");
        assert!(
            events.is_empty(),
            "gasless keys are never pruned — expected empty event list, got {} events",
            events.len()
        );
    }

    #[tokio::test]
    async fn prune_key_remove_returns_empty_events() {
        let (mut engine, _tmpdir) = test_helper::new_engine().await;
        let mut txn_batch = RocksDbTransactionBatch::new();
        let version = EngineVersion::latest();

        let result = engine.prune_messages(
            /* fid = */ 1234,
            MessageType::KeyRemove,
            &mut txn_batch,
            &version,
            super::SweepLimit::AtMost(u32::MAX),
        );

        let events = result.expect("KeyRemove prune arm must return Ok");
        assert!(
            events.is_empty(),
            "gasless-key revocations are never pruned — expected empty event list, got {} events",
            events.len()
        );
    }
}

#[cfg(test)]
mod channel_message_shard_engine_boundary_tests {
    use super::MessageValidationError;
    use crate::core::util::FarcasterTime;
    use crate::core::validations::error::ValidationError;
    use crate::mempool::routing::{route_message, MessageRouter, ShardRouter};
    use crate::proto::HubEvent;
    use crate::storage::db::RocksDbTransactionBatch;
    use crate::storage::store::account::HubEventStorageExt;
    use crate::storage::store::test_helper;
    use crate::utils::factory::messages_factory;
    use crate::version::version::{EngineVersion, ProtocolFeature};

    /// Routing sends channel messages to shard 0, and ShardEngine rejects all four types if they
    /// are injected directly. Data-shard replay landing does not widen this: `merge_message` now
    /// has channel arms, but they are reachable only from gated BlockEvent replay and
    /// replication, never from a mempool user message.
    #[tokio::test]
    async fn s4_channel_messages_are_rejected_by_shard_engine_validation() {
        let (mut engine, _tmpdir) = test_helper::new_engine().await;
        let fid = 1234;
        test_helper::register_user(
            fid,
            test_helper::default_signer(),
            test_helper::default_custody_address(),
            &mut engine,
        )
        .await;
        let root_before = engine.trie_root_hash();
        let events_before = HubEvent::get_events(engine.get_stores().db.clone(), 0, None, None)
            .unwrap()
            .events;

        for (message_type, body) in messages_factory::channels::all_message_bodies() {
            let message =
                messages_factory::create_message_with_data(fid, message_type, body, None, None);
            let timestamp = FarcasterTime::new(message.data.as_ref().unwrap().timestamp as u64);
            let mut v25_txn = RocksDbTransactionBatch::new();
            let result = engine.validate_user_message(
                &message,
                &timestamp,
                EngineVersion::V25,
                &mut v25_txn,
            );
            assert!(
                matches!(
                    result,
                    Err(MessageValidationError::InvalidMessageType(value))
                        if value == message_type as i32
                ),
                "{:?} must be rejected by ShardEngine admission, got {:?}",
                message_type,
                result
            );
            assert!(v25_txn.batch.is_empty());

            let mut pre_feature_txn = RocksDbTransactionBatch::new();
            let pre_feature = engine.validate_user_message(
                &message,
                &timestamp,
                EngineVersion::V19,
                &mut pre_feature_txn,
            );
            assert!(matches!(
                pre_feature,
                Err(MessageValidationError::MessageValidationError(
                    ValidationError::InvalidMessageType
                ))
            ));
            assert!(pre_feature_txn.batch.is_empty());
        }
        assert_eq!(engine.trie_root_hash(), root_before);
        assert_eq!(
            HubEvent::get_events(engine.get_stores().db.clone(), 0, None, None)
                .unwrap()
                .events,
            events_before
        );
    }

    /// The four channel arms in `merge_message` carry an `if channel_messages_enabled` guard, so
    /// with the gate off they fall through to the catch-all and reject. That guard — not the
    /// absence of dispatch — is what keeps replay from running before its feature is active.
    #[tokio::test]
    async fn channel_merge_dispatch_falls_through_when_the_feature_gate_is_off() {
        let (engine, _tmpdir) = test_helper::new_engine().await;

        for (message_type, body) in messages_factory::channels::all_message_bodies() {
            let message =
                messages_factory::create_message_with_data(1234, message_type, body, None, None);
            let mut txn = RocksDbTransactionBatch::new();
            let result = engine.merge_message(&message, &mut txn, false, false);
            assert!(matches!(
                result,
                Err(MessageValidationError::InvalidMessageType(value))
                    if value == message_type as i32
            ));
            assert!(
                txn.batch.is_empty(),
                "{:?} must not stage any write when the gate is off",
                message_type
            );
        }
    }

    #[test]
    fn channel_messages_route_to_shard_zero_before_and_after_feature() {
        let router: Box<dyn MessageRouter> = Box::new(ShardRouter {});
        let fid = 1234;
        let num_shards = 2;

        // Straddle the gate: one version with ChannelMessages closed, one with it open. Asserted
        // rather than assumed because a version renumber can silently collapse this pair into a
        // single case, leaving the test green while covering only one side.
        let versions = [EngineVersion::V22, EngineVersion::V25];
        assert!(!versions[0].is_enabled(ProtocolFeature::ChannelMessages));
        assert!(versions[1].is_enabled(ProtocolFeature::ChannelMessages));

        for version in versions {
            for (message_type, body) in messages_factory::channels::all_message_bodies() {
                let message =
                    messages_factory::create_message_with_data(fid, message_type, body, None, None);
                assert_eq!(route_message(&router, &message, num_shards, version), 0);
            }
        }
    }
}
