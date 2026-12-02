use crate::consensus::malachite::network_connector::MalachiteNetworkEvent;
use crate::consensus::validator::StoredValidatorSet;
use crate::consensus::validator::StoredValidatorSets;
use crate::core::types::ShardId;
use crate::mempool::mempool::MempoolRequest;
use crate::proto;
use crate::proto::Block;
pub use informalsystems_malachitebft_core_consensus::Params as ConsensusParams;
pub use informalsystems_malachitebft_core_consensus::State as ConsensusState;
use libp2p::identity::ed25519::{Keypair, SecretKey};
use serde::{Deserialize, Serialize};
use std::time::Duration;
use tokio::sync::oneshot;

#[derive(Clone, Debug)]
pub enum MalachiteEventShard {
    None,
    Shard(u32),
}

#[derive(Debug)]
pub enum SystemMessage {
    MalachiteNetwork(MalachiteEventShard, MalachiteNetworkEvent), // Shard Id and the malachite network event
    Mempool(MempoolRequest),

    DecidedValueForReadNode(proto::DecidedValue),

    BlockRequest {
        block_event_seqnum: u64,
        block_tx: oneshot::Sender<Option<Block>>,
    },

    ReadNodeFinishedInitialSync {
        shard_id: u32,
    },
    ExitWithError(String),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ValidatorSetConfig {
    pub effective_at: u64,
    pub validator_public_keys: Vec<String>,
    pub shard_ids: Vec<u32>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Config {
    pub private_key: String,
    pub num_shards: u32,
    pub shard_ids: Vec<u32>,

    #[serde(with = "humantime_serde")]
    pub step_delta: Duration, // Timeout delta between steps
    #[serde(with = "humantime_serde")]
    pub propose_time: Duration, // Timeout for each propose/prevote/precommit step
    #[serde(with = "humantime_serde")]
    pub prevote_time: Duration, // Timeout for each propose/prevote/precommit step
    #[serde(with = "humantime_serde")]
    pub precommit_time: Duration, // Timeout for each propose/prevote/precommit step
    #[serde(with = "humantime_serde")]
    pub block_time: Duration,

    pub max_messages_per_block: u32,
    validator_sets: Option<Vec<ValidatorSetConfig>>,
    validator_addresses: Option<Vec<String>>, // Deprecated

    // Number of seconds to wait before kicking off start height
    pub consensus_start_delay: u32,
    pub sync_request_timeout: Duration,
    pub sync_status_update_interval: Duration,
    pub reconcile_heartbeat_event: u64,
}

impl Config {
    pub fn keypair(&self) -> Keypair {
        let bytes = hex::decode(&self.private_key).unwrap();
        let secret_key = SecretKey::try_from_bytes(bytes);
        Keypair::from(secret_key.unwrap())
    }

    pub fn with(&self, shard_ids: Vec<u32>, validator_sets: Vec<ValidatorSetConfig>) -> Self {
        Self {
            private_key: self.private_key.clone(),
            num_shards: shard_ids.len() as u32,
            shard_ids,
            block_time: self.block_time,
            propose_time: self.propose_time,
            prevote_time: self.prevote_time,
            precommit_time: self.precommit_time,
            step_delta: self.step_delta,
            max_messages_per_block: self.max_messages_per_block,
            validator_addresses: None,
            validator_sets: Some(validator_sets.clone()),
            consensus_start_delay: self.consensus_start_delay,
            sync_request_timeout: self.sync_request_timeout,
            sync_status_update_interval: self.sync_status_update_interval,
            reconcile_heartbeat_event: self.reconcile_heartbeat_event,
        }
    }

    pub fn get_validator_set_config(&self, shard_id: u32) -> Vec<ValidatorSetConfig> {
        if let Some(sets) = &self.validator_sets {
            assert!(!sets.is_empty());
            return sets.to_vec();
        }

        if let Some(addresses) = &self.validator_addresses {
            assert!(!addresses.is_empty());
            return vec![ValidatorSetConfig {
                effective_at: 0,
                validator_public_keys: addresses.clone(),
                shard_ids: vec![shard_id],
            }];
        }

        panic!("No validator configuration provided")
    }

    /// Public keys (hex) of the most recent validator set for every shard the
    /// config governs, unioned. This is the "current + about-to-be" validator
    /// set across all shards — used to classify validator peers in the mesh view
    /// and to gate the mesh-diagnostics responder. It needs no block height: the
    /// last entry for a shard is its highest-`effective_at` (latest) set, and we
    /// union across shards so a per-shard rotation can't drop a shard's
    /// validators. Entries are config-ordered ascending by `effective_at`.
    pub fn latest_validator_public_keys(&self) -> Vec<String> {
        let entries = self.get_validator_set_config(self.shard_ids.first().copied().unwrap_or(0));
        let shards: std::collections::BTreeSet<u32> = entries
            .iter()
            .flat_map(|s| s.shard_ids.iter().copied())
            .collect();
        shards
            .into_iter()
            .filter_map(|shard| {
                entries
                    .iter()
                    .filter(|s| s.shard_ids.contains(&shard))
                    .last()
                    .map(|s| s.validator_public_keys.clone())
            })
            .flatten()
            .collect()
    }

    /// Public keys (hex) of the validators that can still sign for some shard: for each
    /// shard, the set active at that shard's height in `heights` and every set that takes
    /// effect later. A shard missing from `heights` keeps all of its sets. A set is chosen
    /// the same way as [`StoredValidatorSets::get_validator_set`], which falls back to the
    /// first configured set.
    pub fn current_and_upcoming_validator_public_keys(
        &self,
        heights: &std::collections::HashMap<u32, u64>,
    ) -> Vec<String> {
        let entries = self.get_validator_set_config(self.shard_ids.first().copied().unwrap_or(0));
        let shards: std::collections::BTreeSet<u32> = entries
            .iter()
            .flat_map(|s| s.shard_ids.iter().copied())
            .collect();
        let mut keys = std::collections::BTreeSet::new();
        for shard in shards {
            let height = heights.get(&shard).copied().unwrap_or(0);
            let mut current = &entries[0];
            for entry in &entries {
                if entry.shard_ids.contains(&shard)
                    && entry.effective_at <= height
                    && entry.effective_at > current.effective_at
                {
                    current = entry;
                }
            }
            keys.extend(current.validator_public_keys.iter().cloned());
            for entry in &entries {
                if entry.shard_ids.contains(&shard) && entry.effective_at > current.effective_at {
                    keys.extend(entry.validator_public_keys.iter().cloned());
                }
            }
        }
        keys.into_iter().collect()
    }

    pub fn to_stored_validator_sets(&self, shard_id: u32) -> StoredValidatorSets {
        let validator_set_config = self.get_validator_set_config(shard_id);
        let validator_sets = validator_set_config
            .iter()
            .map(|config| StoredValidatorSet::new(ShardId::new(shard_id), &config))
            .collect();

        StoredValidatorSets::new(shard_id, validator_sets)
    }
}

impl Default for Config {
    fn default() -> Self {
        Self {
            private_key: hex::encode(SecretKey::generate()),
            shard_ids: vec![1],
            num_shards: 1,
            propose_time: Duration::from_millis(1000),
            prevote_time: Duration::from_millis(500),
            precommit_time: Duration::from_millis(500),
            step_delta: Duration::from_millis(500),
            block_time: Duration::from_millis(1000),
            max_messages_per_block: 1000,
            validator_addresses: None,
            validator_sets: None,
            consensus_start_delay: 2,
            sync_request_timeout: Duration::from_secs(2),
            sync_status_update_interval: Duration::from_secs(10),
            reconcile_heartbeat_event: 0,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    fn vset(effective_at: u64, shard_ids: Vec<u32>, keys: &[&str]) -> ValidatorSetConfig {
        ValidatorSetConfig {
            effective_at,
            validator_public_keys: keys.iter().map(|k| k.to_string()).collect(),
            shard_ids,
        }
    }

    #[test]
    fn latest_validator_keys_unions_last_entry_per_shard() {
        // shard 0 rotates at 100 (C -> D), shard 2 rotates at 200 (adds E, drops
        // A/B/D), shard 1 keeps the genesis set.
        let config = Config::default().with(
            vec![0, 1, 2],
            vec![
                vset(0, vec![0, 1, 2], &["A", "B", "C"]),
                vset(100, vec![0], &["A", "B", "D"]),
                vset(200, vec![2], &["C", "E"]),
            ],
        );
        let keys: HashSet<String> = config.latest_validator_public_keys().into_iter().collect();
        // shard0 latest [A,B,D] ∪ shard1 [A,B,C] ∪ shard2 [C,E].
        let expected: HashSet<String> = ["A", "B", "C", "D", "E"]
            .iter()
            .map(|s| s.to_string())
            .collect();
        assert_eq!(keys, expected);
    }

    #[test]
    fn latest_validator_keys_excludes_removed_validator() {
        // Single shard so there is no cross-shard survival: C is dropped in the
        // latest set and must not appear in the result.
        let config = Config::default().with(
            vec![0],
            vec![
                vset(0, vec![0], &["A", "B", "C"]),
                vset(100, vec![0], &["A", "B"]),
            ],
        );
        let keys: HashSet<String> = config.latest_validator_public_keys().into_iter().collect();
        let expected: HashSet<String> = ["A", "B"].iter().map(|s| s.to_string()).collect();
        assert_eq!(keys, expected);
        assert!(
            !keys.contains("C"),
            "a validator removed in the latest set must be excluded"
        );
    }
    fn keys(config: &Config, heights: &[(u32, u64)]) -> HashSet<String> {
        config
            .current_and_upcoming_validator_public_keys(&heights.iter().copied().collect())
            .into_iter()
            .collect()
    }

    fn set_of(keys: &[&str]) -> HashSet<String> {
        keys.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn current_and_upcoming_keys_drop_sets_replaced_before_the_local_height() {
        let config = Config::default().with(
            vec![0],
            vec![
                vset(0, vec![0], &["A", "B", "C"]),
                vset(100, vec![0], &["A", "B", "D"]),
                vset(200, vec![0], &["B", "E"]),
            ],
        );
        assert_eq!(keys(&config, &[(0, 150)]), set_of(&["A", "B", "D", "E"]));
        assert_eq!(keys(&config, &[(0, 100)]), set_of(&["A", "B", "D", "E"]));
        assert_eq!(
            keys(&config, &[(0, 99)]),
            set_of(&["A", "B", "C", "D", "E"])
        );
        assert_eq!(keys(&config, &[(0, 250)]), set_of(&["B", "E"]));
    }

    #[test]
    fn current_and_upcoming_keys_use_each_shards_own_height() {
        let config = Config::default().with(
            vec![0, 1],
            vec![
                vset(0, vec![0, 1], &["A", "B", "C"]),
                vset(100, vec![0], &["A", "B", "D"]),
                vset(100, vec![1], &["A", "B", "F"]),
            ],
        );
        assert_eq!(
            keys(&config, &[(0, 150), (1, 50)]),
            set_of(&["A", "B", "C", "D", "F"])
        );
        assert_eq!(
            keys(&config, &[(0, 150), (1, 150)]),
            set_of(&["A", "B", "D", "F"])
        );
    }

    #[test]
    fn current_and_upcoming_keys_keep_every_set_for_a_shard_without_a_height() {
        let config = Config::default().with(
            vec![0, 1],
            vec![
                vset(0, vec![0, 1], &["A", "B", "C"]),
                vset(100, vec![0], &["A", "B", "D"]),
                vset(100, vec![1], &["A", "B", "F"]),
            ],
        );
        assert_eq!(
            keys(&config, &[(0, 150)]),
            set_of(&["A", "B", "C", "D", "F"])
        );
        assert_eq!(keys(&config, &[]), set_of(&["A", "B", "C", "D", "F"]));
    }
}
