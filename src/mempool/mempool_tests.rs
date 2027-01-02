#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use tokio::sync::{broadcast, mpsc, oneshot};

    use crate::{
        consensus::consensus::SystemMessage,
        core::util::{to_farcaster_time, FarcasterTime},
        mempool::mempool::{self, Mempool, MempoolMessagesRequest},
        network::gossip::{Config, SnapchainGossip},
        proto::{
            self, Block, BlockHeader, FarcasterNetwork, Height, ShardChunk, ShardHeader,
            StorageUnitType, Transaction,
        },
        storage::store::{
            account::{make_ts_hash, ChannelModerateStore, DerivedIndexGate},
            block_engine::BlockEngine,
            block_engine_test_helpers,
            engine::ShardEngine,
            mempool_poller::MempoolMessage,
            test_helper::{self, commit_event, default_storage_event, FID_FOR_TEST},
        },
        storage::util::bytes_compare,
        utils::{
            factory::{
                events_factory,
                messages_factory::{self, storage_lend::create_storage_lend},
            },
            statsd_wrapper::StatsdClientWrapper,
        },
        version::version::EngineVersion,
    };

    use self::test_helper::{default_custody_address, default_signer};

    use std::time::Duration;

    use crate::mempool::mempool::{MempoolRequest, MempoolSource};
    use crate::mempool::routing::{MessageRouter, ShardRouter};
    use crate::utils::factory::signers::generate_signer;
    use crate::utils::factory::username_factory;
    use libp2p::identity::ed25519::Keypair;
    use messages_factory::casts::create_cast_add;
    use messages_factory::user_data::create_user_data_add;

    const HOST_FOR_TEST: &str = "127.0.0.1";
    const PORT_FOR_TEST: u32 = 9388;

    fn live_at_lww_compare(a: &proto::Message, b: &proto::Message) -> i8 {
        let a_data = a.data.as_ref().unwrap();
        let b_data = b.data.as_ref().unwrap();
        let a_ts_hash = make_ts_hash(a_data.timestamp, &a.hash).unwrap();
        let b_ts_hash = make_ts_hash(b_data.timestamp, &b.hash).unwrap();
        bytes_compare(&a_ts_hash, &b_ts_hash)
    }

    async fn setup(
        config: Option<Config>,
        enable_rate_limits: bool,
        num_shards: u32,
    ) -> (
        HashMap<u32, ShardEngine>,
        BlockEngine,
        Option<SnapchainGossip>,
        Mempool,
        mpsc::Sender<MempoolRequest>,
        mpsc::Sender<MempoolMessagesRequest>,
        broadcast::Sender<ShardChunk>,
        broadcast::Sender<Block>,
        mpsc::Receiver<SystemMessage>,
    ) {
        setup_for_network(
            config,
            enable_rate_limits,
            num_shards,
            FarcasterNetwork::Devnet,
        )
        .await
    }

    async fn setup_for_network(
        config: Option<Config>,
        enable_rate_limits: bool,
        num_shards: u32,
        network: FarcasterNetwork,
    ) -> (
        HashMap<u32, ShardEngine>,
        BlockEngine,
        Option<SnapchainGossip>,
        Mempool,
        mpsc::Sender<MempoolRequest>,
        mpsc::Sender<MempoolMessagesRequest>,
        broadcast::Sender<ShardChunk>,
        broadcast::Sender<Block>,
        mpsc::Receiver<SystemMessage>,
    ) {
        let mut mempool_config = mempool::Config::default();
        mempool_config.enable_rate_limits = enable_rate_limits;
        setup_with_mempool_config(config, mempool_config, num_shards, network).await
    }

    async fn setup_with_mempool_config(
        config: Option<Config>,
        mempool_config: mempool::Config,
        num_shards: u32,
        network: FarcasterNetwork,
    ) -> (
        HashMap<u32, ShardEngine>,
        BlockEngine,
        Option<SnapchainGossip>,
        Mempool,
        mpsc::Sender<MempoolRequest>,
        mpsc::Sender<MempoolMessagesRequest>,
        broadcast::Sender<ShardChunk>,
        broadcast::Sender<Block>,
        mpsc::Receiver<SystemMessage>,
    ) {
        let keypair = Keypair::generate();
        let statsd_client = StatsdClientWrapper::new(
            cadence::StatsdClient::builder("", cadence::NopMetricSink {}).build(),
            true,
        );

        let (system_tx, system_rx) = mpsc::channel::<SystemMessage>(100);
        let (mempool_tx, mempool_rx) = mpsc::channel(100);
        let (messages_request_tx, messages_request_rx) = mpsc::channel(100);
        let (shard_decision_tx, shard_decision_rx) = broadcast::channel(100);
        let (block_decision_tx, block_decision_rx) = broadcast::channel(100);
        let mut shard_senders = HashMap::new();
        let mut shard_stores = HashMap::new();
        let mut engines = HashMap::new();
        for i in 1..num_shards + 1 {
            let (engine, _) = test_helper::new_engine().await;
            shard_senders.insert(i, engine.get_senders());
            shard_stores.insert(i, engine.get_stores());
            engines.insert(i, engine);
        }

        let (block_engine, _) = block_engine_test_helpers::setup();

        let gossip = match config {
            Some(config) => Some(
                SnapchainGossip::create(
                    keypair.clone(),
                    &config,
                    Some(system_tx),
                    false,
                    network,
                    statsd_client.clone(),
                )
                .await
                .unwrap(),
            ),
            None => None,
        };
        let gossip_tx = match &gossip {
            Some(gossip) => gossip.tx.clone(),
            None => mpsc::channel(100).0,
        };

        let mempool = Mempool::new(
            mempool_config,
            network,
            mempool_rx,
            messages_request_rx,
            num_shards,
            shard_stores,
            block_engine.stores(),
            gossip_tx,
            shard_decision_rx,
            block_decision_rx,
            statsd_client,
        );

        (
            engines,
            block_engine,
            gossip,
            mempool,
            mempool_tx,
            messages_request_tx,
            shard_decision_tx,
            block_decision_tx,
            system_rx,
        )
    }

    #[tokio::test]
    async fn s4_mempool_wall_clock_rejects_channels_before_v25_and_admits_them_at_v25() {
        let (_, _, _, mut pre_v25_mempool, _, _, _, _, _) =
            setup_for_network(None, false, 1, FarcasterNetwork::Mainnet).await;
        let (_, _, _, mut v25_mempool, _, _, _, _, _) =
            setup_for_network(None, false, 1, FarcasterNetwork::Devnet).await;

        for (message_type, body) in messages_factory::channels::all_message_bodies() {
            // Timestamp zero is deliberately from the pre-cutover regime. Channel embedded
            // timestamps are inert, so wall-clock admission changes only with the node version.
            let message =
                messages_factory::create_message_with_data(1234, message_type, body, Some(0), None);
            let error = pre_v25_mempool
                .message_is_valid(0, &MempoolMessage::UserMessage(message.clone()), true)
                .unwrap_err();
            assert_eq!(error.message, "channel messages not yet active");
            assert!(v25_mempool
                .message_is_valid(0, &MempoolMessage::UserMessage(message), true)
                .is_ok());
        }
    }

    #[tokio::test]
    async fn test_channel_moderate_dedup_uses_the_full_message_key() {
        let (_, block_engine, _, mut mempool, _, _, _, _, _) = setup(None, false, 1).await;
        let fid = 1234;
        let timestamp = messages_factory::farcaster_time();
        let channel_id = vec![0x11; 32];
        let moderate = |cast_byte| {
            messages_factory::create_message_with_data(
                fid,
                proto::MessageType::ChannelModerate,
                proto::message_data::Body::ChannelModerateBody(proto::ChannelModerateBody {
                    channel_id: channel_id.clone(),
                    cast_hash: vec![cast_byte; 20],
                    action: proto::ChannelModerateAction::Hide as i32,
                }),
                Some(timestamp),
                None,
            )
        };
        let merged = moderate(0x22);
        let distinct_slot = moderate(0x33);
        let stores = block_engine.stores();
        let mut txn = crate::storage::db::RocksDbTransactionBatch::new();
        ChannelModerateStore::merge(
            &stores.channel_moderate_store,
            &merged,
            &mut txn,
            DerivedIndexGate::Write,
        )
        .unwrap();
        stores.db.commit(txn).unwrap();

        assert!(mempool
            .message_is_valid(0, &MempoolMessage::UserMessage(merged.clone()), true,)
            .is_err());
        assert!(mempool
            .message_is_valid(0, &MempoolMessage::UserMessage(distinct_slot), true)
            .is_ok());
    }

    async fn pull_message(
        messages_request_tx: &mpsc::Sender<MempoolMessagesRequest>,
        shard_id: u32,
        expected_message: Option<MempoolMessage>,
    ) {
        // Setup channel to retrieve messages
        let (mempool_retrieval_tx, mempool_retrieval_rx) = oneshot::channel();

        // Query mempool for the messages
        messages_request_tx
            .send(MempoolMessagesRequest {
                shard_id,
                max_messages_per_block: 1,
                message_tx: mempool_retrieval_tx,
            })
            .await
            .unwrap();

        let result = mempool_retrieval_rx.await.unwrap();
        if let Some(expected_message) = expected_message {
            assert_eq!(result.len(), 1);
            assert_eq!(result[0], expected_message)
        } else {
            assert_eq!(result.len(), 0)
        }
    }

    #[tokio::test]
    async fn test_duplicate_user_message_is_invalid() {
        let (mut engines, _, _, mut mempool, _, _, _, _, _) = setup(None, false, 1).await;
        let mut engine = engines.get_mut(&1).unwrap();
        test_helper::register_user(
            1234,
            default_signer(),
            default_custody_address(),
            &mut engine,
        )
        .await;
        let cast = create_cast_add(1234, "hello", None, None);
        let valid = mempool.message_is_valid(1, &MempoolMessage::UserMessage(cast.clone()), true);
        assert!(valid.is_ok());
        test_helper::commit_message(&mut engine, &cast).await;
        let valid = mempool.message_is_valid(1, &MempoolMessage::UserMessage(cast.clone()), true);
        assert!(!valid.is_ok())
    }

    #[tokio::test]
    async fn test_duplicate_block_event_is_invalid() {
        let (mut engines, _, _, mut mempool, _, _, _, _, _) = setup(None, false, 1).await;
        let mut engine = engines.get_mut(&1).unwrap();
        let block_event = events_factory::create_heartbeat_event(1);
        let valid = mempool.message_is_valid(
            1,
            &MempoolMessage::BlockEvent {
                for_shard: 1,
                message: block_event.clone(),
            },
            true,
        );
        assert!(valid.is_ok());

        test_helper::commit_block_events(&mut engine, vec![&block_event]).await;
        let valid = mempool.message_is_valid(
            1,
            &MempoolMessage::BlockEvent {
                for_shard: 1,
                message: block_event.clone(),
            },
            true,
        );
        assert!(!valid.is_ok())
    }

    #[tokio::test]
    async fn test_duplicate_onchain_event_is_valid() {
        let (mut engines, _, _, mut mempool, _, _, _, _, _) = setup(None, false, 1).await;
        let mut engine = engines.get_mut(&1).unwrap();
        let onchain_event = events_factory::create_rent_event(
            1234,
            10,
            proto::StorageUnitType::UnitType2025,
            false,
            proto::FarcasterNetwork::Devnet,
        );
        let valid = mempool.message_is_valid(
            1,
            &MempoolMessage::OnchainEvent(onchain_event.clone()),
            true,
        );
        assert!(valid.is_ok());
        test_helper::commit_event(&mut engine, &onchain_event).await;
        let valid = mempool.message_is_valid(
            1,
            &MempoolMessage::OnchainEvent(onchain_event.clone()),
            true,
        );
        // Mempool allows duplicate on-chain events
        assert!(valid.is_ok())
    }

    #[tokio::test]
    async fn test_duplicate_fname_transfer_is_valid() {
        let (mut engines, _, _, mut mempool, _, _, _, _, _) = setup(None, false, 1).await;
        let mut engine = engines.get_mut(&1).unwrap();
        test_helper::register_user(
            1,
            default_signer(),
            hex::decode("8773442740c17c9d0f0b87022c722f9a136206ed").unwrap(),
            &mut engine,
        )
        .await;
        let signer = alloy_signer_local::PrivateKeySigner::random();
        let fname_transfer =
            username_factory::create_transfer(1, "farcaster", None, None, None, signer.clone());
        let valid = mempool.message_is_valid(
            1,
            &MempoolMessage::FnameTransfer(fname_transfer.clone()),
            true,
        );
        assert!(valid.is_ok());
        test_helper::commit_fname_transfer(&mut engine, &fname_transfer).await;

        // Transferring the same fname again should be valid
        let fname_transfer =
            username_factory::create_transfer(2, "farcaster", None, Some(1), None, signer);
        let valid =
            mempool.message_is_valid(1, &MempoolMessage::FnameTransfer(fname_transfer), true);
        assert!(valid.is_ok())
    }

    #[tokio::test]
    async fn test_rate_limits_applied() {
        let (mut engines, _, _, mut mempool, _, _, _, _, _) = setup(None, true, 1).await;
        let mut engine = engines.get_mut(&1).unwrap();

        let id_register_event = events_factory::create_id_register_event(
            FID_FOR_TEST,
            proto::IdRegisterEventType::Register,
            default_custody_address(),
            None,
        );
        commit_event(&mut engine, &id_register_event).await;
        let signer_event = events_factory::create_signer_event(
            FID_FOR_TEST,
            default_signer(),
            proto::SignerEventType::Add,
            None,
            None,
        );
        commit_event(&mut engine, &signer_event).await;

        let cast = create_cast_add(FID_FOR_TEST, "hello", None, None);
        let valid = mempool.message_is_valid(1, &MempoolMessage::UserMessage(cast), true);
        assert!(!valid.is_ok());

        commit_event(&mut engine, &default_storage_event(FID_FOR_TEST)).await;

        let cast = create_cast_add(FID_FOR_TEST, "hello", None, None);
        let valid = mempool.message_is_valid(1, &MempoolMessage::UserMessage(cast), true);
        assert!(valid.is_ok());
    }

    /// Pull-time `message_is_valid` (`at_admission = false`) must not invoke the
    /// rate limiter — the token was already consumed at admission, and re-running
    /// the check would double-charge the bucket and silently drop accepted messages
    /// before they ever reach the engine. Same fixture as `test_rate_limits_applied`
    /// (FID registered with no storage rent → admission rejects on rate-limit), but
    /// flipping the flag to `false` must turn the rate-limit branch into a no-op
    /// and leave the message admissible by all other criteria.
    #[tokio::test]
    async fn test_rate_limits_skipped_at_pull_time() {
        let (mut engines, _, _, mut mempool, _, _, _, _, _) = setup(None, true, 1).await;
        let mut engine = engines.get_mut(&1).unwrap();

        let id_register_event = events_factory::create_id_register_event(
            FID_FOR_TEST,
            proto::IdRegisterEventType::Register,
            default_custody_address(),
            None,
        );
        commit_event(&mut engine, &id_register_event).await;
        let signer_event = events_factory::create_signer_event(
            FID_FOR_TEST,
            default_signer(),
            proto::SignerEventType::Add,
            None,
            None,
        );
        commit_event(&mut engine, &signer_event).await;

        // Sanity: at admission, an FID with no storage rent fails the rate limit.
        let cast = create_cast_add(FID_FOR_TEST, "hello", None, None);
        let admission_result =
            mempool.message_is_valid(1, &MempoolMessage::UserMessage(cast.clone()), true);
        assert!(
            admission_result.is_err(),
            "without storage rent the admission-time rate limit must reject"
        );

        // At pull time the same fixture must be admissible — the rate limiter is
        // gated off and only the cheap idempotent checks (feature gate, BlockEvent
        // shard, post-merge dedup) run.
        let pull_result = mempool.message_is_valid(1, &MempoolMessage::UserMessage(cast), false);
        assert!(
            pull_result.is_ok(),
            "at_admission=false must skip the rate limiter so already-admitted \
             messages survive being re-validated on the way out of the buffer"
        );
    }

    #[tokio::test]
    async fn test_copying_fname_transfer() {
        let (
            _,
            _,
            _,
            mut mempool,
            mempool_tx,
            _request_tx,
            _shard_decision_tx,
            _block_decision_tx,
            _,
        ) = setup(None, false, 2).await;
        tokio::spawn(async move {
            mempool.run().await;
        });

        let first_fid = 20270;
        let second_fid = 211428;
        // Ensure that the two fids are routed to different shards
        let router = ShardRouter {};
        assert_ne!(
            router.route_fid(first_fid, 2),
            router.route_fid(second_fid, 2)
        );

        // Make sure both transfers are routed to both shards
        let signer = alloy_signer_local::PrivateKeySigner::random();
        let fname_transfer = username_factory::create_transfer(
            first_fid,
            "farcaster",
            None,
            Some(second_fid),
            None,
            signer.clone(),
        );
        mempool_tx
            .send(MempoolRequest::AddMessage(
                MempoolMessage::FnameTransfer(fname_transfer.clone()),
                MempoolSource::Local,
                None,
            ))
            .await
            .unwrap();

        let fname_transfer = username_factory::create_transfer(
            second_fid,
            "farcaster",
            None,
            Some(first_fid),
            None,
            signer,
        );
        mempool_tx
            .send(MempoolRequest::AddMessage(
                MempoolMessage::FnameTransfer(fname_transfer.clone()),
                MempoolSource::Local,
                None,
            ))
            .await
            .unwrap();

        let (req, res) = oneshot::channel();
        mempool_tx.send(MempoolRequest::GetSize(req)).await.unwrap();
        let size = res.await.unwrap();
        assert_eq!(*size.get(&1).unwrap(), 2);
        assert_eq!(*size.get(&2).unwrap(), 2);
    }

    #[tokio::test]
    async fn test_mempool_size() {
        let (
            _,
            _,
            _,
            mut mempool,
            mempool_tx,
            _request_tx,
            _shard_decision_tx,
            _block_decision_tx,
            _,
        ) = setup(None, false, 1).await;
        tokio::spawn(async move {
            mempool.run().await;
        });

        let (req, res) = oneshot::channel();
        mempool_tx.send(MempoolRequest::GetSize(req)).await.unwrap();
        let size = res.await.unwrap();
        assert_eq!(size.len(), 0);

        mempool_tx
            .send(MempoolRequest::AddMessage(
                MempoolMessage::UserMessage(create_cast_add(123, "hello", None, None)),
                MempoolSource::Local,
                None,
            ))
            .await
            .unwrap();
        mempool_tx
            .send(MempoolRequest::AddMessage(
                MempoolMessage::UserMessage(create_cast_add(435, "hello2", None, None)),
                MempoolSource::Local,
                None,
            ))
            .await
            .unwrap();

        let (req, res) = oneshot::channel();
        mempool_tx.send(MempoolRequest::GetSize(req)).await.unwrap();
        let size = res.await.unwrap();
        assert_eq!(size.len(), 1);
        assert_eq!(size[&1], 2);
    }

    #[tokio::test]
    async fn test_live_at_mempool_coalesces_newer_messages() {
        let (
            mut engines,
            _,
            _,
            mut mempool,
            mempool_tx,
            messages_request_tx,
            _shard_decision_tx,
            _block_decision_tx,
            _,
        ) = setup(None, false, 1).await;
        tokio::spawn(async move {
            mempool.run().await;
        });

        let mut engine = engines.get_mut(&1).unwrap();
        commit_event(&mut engine, &default_storage_event(FID_FOR_TEST)).await;

        let older = create_user_data_add(
            FID_FOR_TEST,
            proto::UserDataType::LiveAt,
            &"https://example.com/one".to_string(),
            Some(10),
            None,
        );
        let newer = create_user_data_add(
            FID_FOR_TEST,
            proto::UserDataType::LiveAt,
            &"https://example.com/two".to_string(),
            Some(11),
            None,
        );

        mempool_tx
            .send(MempoolRequest::AddMessage(
                MempoolMessage::UserMessage(older),
                MempoolSource::Local,
                None,
            ))
            .await
            .unwrap();
        mempool_tx
            .send(MempoolRequest::AddMessage(
                MempoolMessage::UserMessage(newer.clone()),
                MempoolSource::Local,
                None,
            ))
            .await
            .unwrap();

        tokio::time::sleep(Duration::from_millis(50)).await;
        let (req, res) = oneshot::channel();
        mempool_tx.send(MempoolRequest::GetSize(req)).await.unwrap();
        let size = res.await.unwrap();
        assert_eq!(size[&1], 1);
        pull_message(
            &messages_request_tx,
            1,
            Some(MempoolMessage::UserMessage(newer)),
        )
        .await;
    }

    #[tokio::test]
    async fn test_live_at_mempool_rejects_older_message() {
        let (
            mut engines,
            _,
            _,
            mut mempool,
            mempool_tx,
            _messages_request_tx,
            _shard_decision_tx,
            _block_decision_tx,
            _,
        ) = setup(None, false, 1).await;
        tokio::spawn(async move {
            mempool.run().await;
        });

        let mut engine = engines.get_mut(&1).unwrap();
        commit_event(&mut engine, &default_storage_event(FID_FOR_TEST)).await;

        let newer = create_user_data_add(
            FID_FOR_TEST,
            proto::UserDataType::LiveAt,
            &"https://example.com/two".to_string(),
            Some(11),
            None,
        );
        let older = create_user_data_add(
            FID_FOR_TEST,
            proto::UserDataType::LiveAt,
            &"https://example.com/one".to_string(),
            Some(10),
            None,
        );

        let (newer_tx, newer_rx) = oneshot::channel();
        mempool_tx
            .send(MempoolRequest::AddMessage(
                MempoolMessage::UserMessage(newer),
                MempoolSource::Local,
                Some(newer_tx),
            ))
            .await
            .unwrap();
        assert!(newer_rx.await.unwrap().is_ok());

        let (older_tx, older_rx) = oneshot::channel();
        mempool_tx
            .send(MempoolRequest::AddMessage(
                MempoolMessage::UserMessage(older),
                MempoolSource::Local,
                Some(older_tx),
            ))
            .await
            .unwrap();
        assert!(older_rx.await.unwrap().is_err());
    }

    #[tokio::test]
    async fn test_live_at_mempool_coalesces_same_second_by_hash() {
        let (
            mut engines,
            _,
            _,
            mut mempool,
            mempool_tx,
            messages_request_tx,
            _shard_decision_tx,
            _block_decision_tx,
            _,
        ) = setup(None, false, 1).await;
        tokio::spawn(async move {
            mempool.run().await;
        });

        let mut engine = engines.get_mut(&1).unwrap();
        commit_event(&mut engine, &default_storage_event(FID_FOR_TEST)).await;

        let first = create_user_data_add(
            FID_FOR_TEST,
            proto::UserDataType::LiveAt,
            &"https://example.com/one".to_string(),
            Some(10),
            None,
        );
        let second = create_user_data_add(
            FID_FOR_TEST,
            proto::UserDataType::LiveAt,
            &"https://example.com/two".to_string(),
            Some(10),
            None,
        );
        let (lower, higher) = if live_at_lww_compare(&first, &second) < 0 {
            (first, second)
        } else {
            (second, first)
        };

        mempool_tx
            .send(MempoolRequest::AddMessage(
                MempoolMessage::UserMessage(lower),
                MempoolSource::Local,
                None,
            ))
            .await
            .unwrap();
        mempool_tx
            .send(MempoolRequest::AddMessage(
                MempoolMessage::UserMessage(higher.clone()),
                MempoolSource::Local,
                None,
            ))
            .await
            .unwrap();

        tokio::time::sleep(Duration::from_millis(50)).await;
        let (req, res) = oneshot::channel();
        mempool_tx.send(MempoolRequest::GetSize(req)).await.unwrap();
        let size = res.await.unwrap();
        assert_eq!(size[&1], 1);
        pull_message(
            &messages_request_tx,
            1,
            Some(MempoolMessage::UserMessage(higher)),
        )
        .await;
    }

    #[tokio::test]
    async fn test_live_at_mempool_coalesces_repeated_clear_heartbeats() {
        let (
            mut engines,
            _,
            _,
            mut mempool,
            mempool_tx,
            messages_request_tx,
            _shard_decision_tx,
            _block_decision_tx,
            _,
        ) = setup(None, false, 1).await;
        tokio::spawn(async move {
            mempool.run().await;
        });

        let mut engine = engines.get_mut(&1).unwrap();
        commit_event(&mut engine, &default_storage_event(FID_FOR_TEST)).await;

        let first_clear = create_user_data_add(
            FID_FOR_TEST,
            proto::UserDataType::LiveAt,
            &"".to_string(),
            Some(10),
            None,
        );
        let second_clear = create_user_data_add(
            FID_FOR_TEST,
            proto::UserDataType::LiveAt,
            &"".to_string(),
            Some(11),
            None,
        );

        mempool_tx
            .send(MempoolRequest::AddMessage(
                MempoolMessage::UserMessage(first_clear),
                MempoolSource::Local,
                None,
            ))
            .await
            .unwrap();
        mempool_tx
            .send(MempoolRequest::AddMessage(
                MempoolMessage::UserMessage(second_clear.clone()),
                MempoolSource::Local,
                None,
            ))
            .await
            .unwrap();

        tokio::time::sleep(Duration::from_millis(50)).await;
        let (req, res) = oneshot::channel();
        mempool_tx.send(MempoolRequest::GetSize(req)).await.unwrap();
        let size = res.await.unwrap();
        assert_eq!(size[&1], 1);
        pull_message(
            &messages_request_tx,
            1,
            Some(MempoolMessage::UserMessage(second_clear)),
        )
        .await;
    }

    #[tokio::test]
    async fn test_live_at_mempool_rejects_fid_without_storage() {
        let (
            _,
            _,
            _,
            mut mempool,
            mempool_tx,
            _messages_request_tx,
            _shard_decision_tx,
            _block_decision_tx,
            _,
        ) = setup(None, false, 1).await;
        tokio::spawn(async move {
            mempool.run().await;
        });

        let live_at = create_user_data_add(
            FID_FOR_TEST,
            proto::UserDataType::LiveAt,
            &"https://example.com/live".to_string(),
            None,
            None,
        );

        let (reply_tx, reply_rx) = oneshot::channel();
        mempool_tx
            .send(MempoolRequest::AddMessage(
                MempoolMessage::UserMessage(live_at),
                MempoolSource::Local,
                Some(reply_tx),
            ))
            .await
            .unwrap();

        let result = reply_rx.await.unwrap();
        assert!(result.is_err());
        assert!(result.unwrap_err().message.contains("rate limit exceeded"));
    }

    #[tokio::test]
    async fn test_live_at_mempool_removes_index_after_commit() {
        let (
            mut engines,
            _,
            _,
            mut mempool,
            mempool_tx,
            messages_request_tx,
            shard_decision_tx,
            _block_decision_tx,
            _,
        ) = setup(None, false, 1).await;
        tokio::spawn(async move {
            mempool.run().await;
        });

        let mut engine = engines.get_mut(&1).unwrap();
        commit_event(&mut engine, &default_storage_event(FID_FOR_TEST)).await;

        let live_at = create_user_data_add(
            FID_FOR_TEST,
            proto::UserDataType::LiveAt,
            &"https://example.com/live".to_string(),
            None,
            None,
        );
        mempool_tx
            .send(MempoolRequest::AddMessage(
                MempoolMessage::UserMessage(live_at.clone()),
                MempoolSource::Local,
                None,
            ))
            .await
            .unwrap();

        tokio::time::sleep(Duration::from_millis(50)).await;

        let chunk = ShardChunk {
            header: Some(ShardHeader {
                height: Some(Height {
                    shard_index: 1,
                    block_number: 1,
                }),
                timestamp: 0,
                parent_hash: vec![],
                shard_root: vec![],
                transactions_root: vec![],
            }),
            hash: vec![],
            transactions: vec![Transaction {
                fid: FID_FOR_TEST,
                user_messages: vec![live_at],
                system_messages: vec![],
                account_root: vec![],
            }],
            commits: None,
        };
        shard_decision_tx.send(chunk).unwrap();

        tokio::time::sleep(Duration::from_millis(50)).await;
        pull_message(&messages_request_tx, 1, None).await;
    }

    #[tokio::test]
    async fn test_storage_lend_commit_invalidates_live_at_rate_limiters() {
        let (
            _engines,
            _,
            _,
            mut mempool,
            mempool_tx,
            messages_request_tx,
            shard_decision_tx,
            _block_decision_tx,
            _,
        ) = setup(None, true, 1).await;
        tokio::spawn(async move {
            mempool.run().await;
        });

        let storage_lend = create_storage_lend(
            FID_FOR_TEST,
            FID_FOR_TEST + 1,
            1,
            StorageUnitType::UnitType2025,
            None,
            Some(&default_signer()),
        );
        mempool_tx
            .send(MempoolRequest::AddMessage(
                MempoolMessage::UserMessage(storage_lend.clone()),
                MempoolSource::Local,
                None,
            ))
            .await
            .unwrap();

        tokio::time::sleep(Duration::from_millis(50)).await;

        let chunk = ShardChunk {
            header: Some(ShardHeader {
                height: Some(Height {
                    shard_index: 1,
                    block_number: 1,
                }),
                timestamp: 0,
                parent_hash: vec![],
                shard_root: vec![],
                transactions_root: vec![],
            }),
            hash: vec![],
            transactions: vec![Transaction {
                fid: FID_FOR_TEST,
                user_messages: vec![storage_lend],
                system_messages: vec![],
                account_root: vec![],
            }],
            commits: None,
        };
        shard_decision_tx.send(chunk).unwrap();

        tokio::time::sleep(Duration::from_millis(50)).await;
        pull_message(&messages_request_tx, 1, None).await;
    }

    #[tokio::test]
    async fn test_mempool_prioritization() {
        let (
            _,
            _,
            _,
            mut mempool,
            mempool_tx,
            messages_request_tx,
            _shard_decision_tx,
            _block_decision_tx,
            _,
        ) = setup(None, false, 1).await;

        // Spawn mempool task
        tokio::spawn(async move {
            mempool.run().await;
        });

        let fid = 1234;
        // Cast has lower timestamp and arrives first, but onchain event is still processed first
        let onchain_event = events_factory::create_rent_event(
            fid,
            1,
            proto::StorageUnitType::UnitType2025,
            false,
            proto::FarcasterNetwork::Devnet,
        );

        let cast = create_cast_add(
            fid,
            "hello",
            Some(to_farcaster_time(onchain_event.block_timestamp * 1000).unwrap() as u32 - 1),
            None,
        );

        mempool_tx
            .send(MempoolRequest::AddMessage(
                MempoolMessage::UserMessage(cast.clone()),
                MempoolSource::Local,
                None,
            ))
            .await
            .unwrap();

        mempool_tx
            .send(MempoolRequest::AddMessage(
                MempoolMessage::OnchainEvent(onchain_event.clone()),
                MempoolSource::Local,
                None,
            ))
            .await
            .unwrap();

        // Wait for processing
        tokio::time::sleep(Duration::from_secs(1)).await;

        pull_message(
            &messages_request_tx,
            1,
            Some(MempoolMessage::OnchainEvent(onchain_event)),
        )
        .await;
        pull_message(
            &messages_request_tx,
            1,
            Some(MempoolMessage::UserMessage(cast.clone())),
        )
        .await;
    }

    #[tokio::test]
    async fn test_mempool_eviction() {
        let (
            mut engines,
            _,
            _,
            mut mempool,
            mempool_tx,
            messages_request_tx,
            shard_decision_tx,
            _block_decision_tx,
            _,
        ) = setup(None, false, 1).await;
        let mut engine = engines.get_mut(&1).unwrap();
        test_helper::register_user(
            1234,
            default_signer(),
            default_custody_address(),
            &mut engine,
        )
        .await;

        // Spawn mempool task
        tokio::spawn(async move {
            mempool.run().await;
        });

        let fid = 1234;

        let cast1 = create_cast_add(fid, "hello", None, None);
        let cast2 = create_cast_add(fid, "world", None, None);

        let _ = mempool_tx
            .send(MempoolRequest::AddMessage(
                MempoolMessage::UserMessage(cast1.clone()),
                MempoolSource::Local,
                None,
            ))
            .await;
        let _ = mempool_tx
            .send(MempoolRequest::AddMessage(
                MempoolMessage::UserMessage(cast2),
                MempoolSource::Local,
                None,
            ))
            .await;

        // Wait for cast processing
        tokio::time::sleep(Duration::from_secs(1)).await;

        let transaction = Transaction {
            fid,
            user_messages: vec![cast1],
            system_messages: vec![],
            account_root: vec![],
        };

        let header = ShardHeader {
            height: Some(Height {
                shard_index: 1,
                block_number: 1,
            }),
            timestamp: 0,
            parent_hash: vec![],
            shard_root: vec![],
            transactions_root: vec![],
        };

        // Create fake chunk with cast1
        let chunk = ShardChunk {
            header: Some(header),
            hash: vec![],
            transactions: vec![transaction],
            commits: None,
        };

        let _ = shard_decision_tx.send(chunk);

        // Wait for chunk processing
        tokio::time::sleep(Duration::from_secs(1)).await;

        // Setup channel to retrieve messages
        let (mempool_retrieval_tx, mempool_retrieval_rx) = oneshot::channel();

        // Query mempool for the messages
        messages_request_tx
            .send(MempoolMessagesRequest {
                shard_id: 1,
                max_messages_per_block: 2,
                message_tx: mempool_retrieval_tx,
            })
            .await
            .unwrap();

        let result = mempool_retrieval_rx.await.unwrap();
        // We expect one of the added casts to have been evicted
        assert_eq!(result.len(), 1);
        assert_eq!(result[0].fid(), fid);
    }
    #[tokio::test]
    async fn test_mempool_eviction_shard0() {
        let (
            _engines,
            mut block_engine,
            _,
            mut mempool,
            mempool_tx,
            messages_request_tx,
            _shard_decision_tx,
            block_decision_tx,
            _,
        ) = setup(None, false, 1).await;
        block_engine_test_helpers::register_user(
            1234,
            default_signer(),
            default_custody_address(),
            5,
            &mut block_engine,
        );

        // Spawn mempool task
        tokio::spawn(async move {
            mempool.run().await;
        });

        let fid = 1234;

        let storage_lend1 = create_storage_lend(
            fid,
            fid + 1,
            1,
            StorageUnitType::UnitType2025,
            Some(1),
            None,
        );

        let storage_lend2 = create_storage_lend(
            fid,
            fid + 1,
            1,
            StorageUnitType::UnitType2025,
            Some(2),
            None,
        );

        let _ = mempool_tx
            .send(MempoolRequest::AddMessage(
                MempoolMessage::UserMessage(storage_lend1.clone()),
                MempoolSource::Local,
                None,
            ))
            .await;

        let _ = mempool_tx
            .send(MempoolRequest::AddMessage(
                MempoolMessage::UserMessage(storage_lend2.clone()),
                MempoolSource::Local,
                None,
            ))
            .await;

        // Wait for processing
        tokio::time::sleep(Duration::from_secs(1)).await;

        let transaction = Transaction {
            fid,
            user_messages: vec![storage_lend1],
            system_messages: vec![],
            account_root: vec![],
        };

        let header = BlockHeader {
            height: Some(Height {
                shard_index: 0,
                block_number: 1,
            }),
            ..Default::default()
        };

        // Create fake block
        let block = Block {
            header: Some(header),
            transactions: vec![transaction],
            ..Default::default()
        };

        let _ = block_decision_tx.send(block);

        // Wait for block processing
        tokio::time::sleep(Duration::from_secs(1)).await;

        // Setup channel to retrieve messages
        let (mempool_retrieval_tx, mempool_retrieval_rx) = oneshot::channel();

        // Query mempool for the messages
        messages_request_tx
            .send(MempoolMessagesRequest {
                shard_id: 0,
                max_messages_per_block: 2,
                message_tx: mempool_retrieval_tx,
            })
            .await
            .unwrap();

        let result = mempool_retrieval_rx.await.unwrap();
        assert_eq!(result.len(), 1);
        assert_eq!(result[0].mempool_key().identity(), storage_lend2.hex_hash())
    }

    #[tokio::test]
    async fn test_mempool_gossip() {
        // Create configs with different ports
        let node1_addr = format!("/ip4/{HOST_FOR_TEST}/udp/{PORT_FOR_TEST}/quic-v1");
        let node2_port = PORT_FOR_TEST + 1;
        let node2_addr = format!("/ip4/{HOST_FOR_TEST}/udp/{node2_port}/quic-v1");
        let config1 = Config::new(node1_addr.clone(), node2_addr.clone());
        let config2 = Config::new(node2_addr.clone(), node1_addr.clone());

        let (
            mut engines1,
            _,
            gossip1,
            mut mempool1,
            mempool_tx1,
            _mempool_requests_tx1,
            _shard_decision_tx1,
            _block_decision_tx1,
            _,
        ) = setup(Some(config1), false, 1).await;
        let (
            mut engines2,
            _,
            gossip2,
            mut mempool2,
            mempool_tx2,
            mempool_requests_tx2,
            _shard_decision_tx1,
            _block_decision_tx1,
            mut system_rx2,
        ) = setup(Some(config2), false, 1).await;

        // Gossiped messages are only admitted from signers registered to their fid.
        test_helper::register_user(
            3214,
            default_signer(),
            default_custody_address(),
            engines1.get_mut(&1).unwrap(),
        )
        .await;
        test_helper::register_user(
            1234,
            default_signer(),
            default_custody_address(),
            engines2.get_mut(&1).unwrap(),
        )
        .await;

        // Spawn gossip tasks
        tokio::spawn(async move {
            gossip1.unwrap().start().await;
        });
        tokio::spawn(async move {
            gossip2.unwrap().start().await;
        });

        // Spawn mempool tasks
        tokio::spawn(async move {
            mempool1.run().await;
        });
        tokio::spawn(async move {
            mempool2.run().await;
        });

        // Wait for connection to establish
        tokio::time::sleep(Duration::from_secs(1)).await;

        // Create a test message
        let cast: proto::Message = create_cast_add(1234, "hello", None, None);
        let cast2: proto::Message = create_cast_add(3214, "hello 2", None, None);

        // Add message to mempool 1
        mempool_tx1
            .send(MempoolRequest::AddMessage(
                MempoolMessage::UserMessage(cast.clone()),
                MempoolSource::Local,
                None,
            ))
            .await
            .unwrap();

        // Inserting the same message twice should not be re-broadcasted
        mempool_tx1
            .send(MempoolRequest::AddMessage(
                MempoolMessage::UserMessage(cast),
                MempoolSource::Local,
                None,
            ))
            .await
            .unwrap();

        // Another message received via gossip should not be re-broadcasted
        mempool_tx1
            .send(MempoolRequest::AddMessage(
                MempoolMessage::UserMessage(cast2),
                MempoolSource::Gossip,
                None,
            ))
            .await
            .unwrap();

        // Wait for gossip
        tokio::time::sleep(Duration::from_secs(1)).await;

        let mut received_messages = 0;
        // Should be received through the system message of gossip 2
        while let Ok(msg) = system_rx2.try_recv() {
            if let SystemMessage::Mempool(mempool_message) = msg {
                // Manually forward to the mempool
                mempool_tx2.send(mempool_message).await.unwrap();
                received_messages += 1;
            }
        }
        assert_eq!(received_messages, 1);

        // Wait for the message to be processed
        tokio::time::sleep(Duration::from_secs(1)).await;

        // Setup channel to retrieve message
        let (mempool_retrieval_tx, mempool_retrieval_rx) = oneshot::channel();

        // Query mempool 2 for the message
        mempool_requests_tx2
            .send(MempoolMessagesRequest {
                shard_id: 1,
                max_messages_per_block: 1,
                message_tx: mempool_retrieval_tx,
            })
            .await
            .unwrap();

        let result = mempool_retrieval_rx.await.unwrap();
        assert_eq!(result.len(), 1); // Only the first cast should be received
        assert_eq!(result[0].fid(), 1234);
    }

    #[tokio::test]
    async fn test_mempool_error() {
        let (
            mut engines,
            _,
            _,
            mut mempool,
            mempool_tx,
            _request_tx,
            _shard_decision_tx,
            _block_decision_tx,
            _,
        ) = setup(None, false, 1).await;
        let mut engine = engines.get_mut(&1).unwrap();

        test_helper::register_user(
            1234,
            default_signer(),
            default_custody_address(),
            &mut engine,
        )
        .await;

        tokio::spawn(async move {
            mempool.run().await;
        });

        let message = create_cast_add(1234, "hello", None, None);

        test_helper::commit_message(&mut engine, &message.clone()).await;

        let (req, res) = oneshot::channel();

        mempool_tx
            .send(MempoolRequest::AddMessage(
                MempoolMessage::UserMessage(message),
                MempoolSource::Local,
                Some(req),
            ))
            .await
            .unwrap();

        let result = res.await.unwrap();

        let error = result.unwrap_err();
        assert_eq!(error.code, "bad_request.duplicate");
    }

    #[tokio::test]
    async fn test_onchain_event_for_migration_routing() {
        // Setup with 2 shards
        let (
            _,
            _,
            _,
            mut mempool,
            mempool_tx,
            messages_request_tx,
            _shard_decision_tx,
            _block_decision_tx,
            _,
        ) = setup(None, false, 2).await;

        tokio::spawn(async move {
            mempool.run().await;
        });

        let fid = 1234;
        // Ensure this FID routes to shard 2
        let router = ShardRouter {};
        assert_eq!(router.route_fid(fid, 2), 1);

        let onchain_event = events_factory::create_rent_event(
            fid,
            10,
            proto::StorageUnitType::UnitType2025,
            false,
            proto::FarcasterNetwork::Devnet,
        );

        mempool_tx
            .send(MempoolRequest::AddMessage(
                MempoolMessage::OnchainEventForMigration(onchain_event.clone()),
                MempoolSource::Local,
                None,
            ))
            .await
            .unwrap();

        // Wait for processing
        tokio::time::sleep(Duration::from_millis(100)).await;

        pull_message(
            &messages_request_tx,
            0,
            Some(MempoolMessage::OnchainEventForMigration(
                onchain_event.clone(),
            )),
        )
        .await;
        pull_message(&messages_request_tx, 1, None).await;
    }

    async fn add_gossiped_message(
        mempool_tx: &mpsc::Sender<MempoolRequest>,
        message: proto::Message,
    ) -> Result<(), crate::core::error::HubError> {
        let (reply_tx, reply_rx) = oneshot::channel();
        mempool_tx
            .send(MempoolRequest::AddMessage(
                MempoolMessage::UserMessage(message),
                MempoolSource::Gossip,
                Some(reply_tx),
            ))
            .await
            .unwrap();
        reply_rx
            .await
            .expect("mempool dropped the reply; the mempool task has likely panicked")
    }

    #[tokio::test]
    async fn test_malformed_gossiped_messages_are_rejected_without_stopping_the_mempool() {
        let (
            mut engines,
            _,
            _,
            mut mempool,
            mempool_tx,
            messages_request_tx,
            _shard_decision_tx,
            _block_decision_tx,
            _,
        ) = setup(None, false, 1).await;
        test_helper::register_user(
            1234,
            default_signer(),
            default_custody_address(),
            engines.get_mut(&1).unwrap(),
        )
        .await;
        tokio::spawn(async move {
            mempool.run().await;
        });

        let mut no_data = create_cast_add(1234, "no data", None, None);
        no_data.data = None;
        no_data.data_bytes = None;

        let mut short_hash = create_cast_add(1234, "short hash", None, None);
        short_hash.hash.truncate(19);

        let mut bad_signature = create_cast_add(1234, "bad signature", None, None);
        bad_signature.signature[0] ^= 0xff;

        for message in [no_data, short_hash, bad_signature] {
            let error = add_gossiped_message(&mempool_tx, message)
                .await
                .unwrap_err();
            assert_eq!(error.code, "bad_request.validation_failure");
        }
        pull_message(&messages_request_tx, 1, None).await;

        let valid = create_cast_add(1234, "valid", None, None);
        add_gossiped_message(&mempool_tx, valid.clone())
            .await
            .unwrap();
        pull_message(
            &messages_request_tx,
            1,
            Some(MempoolMessage::UserMessage(valid)),
        )
        .await;
    }

    #[tokio::test]
    async fn test_oversized_fids_are_not_pooled() {
        let (
            mut engines,
            _,
            _,
            mut mempool,
            mempool_tx,
            messages_request_tx,
            _shard_decision_tx,
            _block_decision_tx,
            _,
        ) = setup(None, false, 1).await;
        test_helper::register_user(
            1234,
            default_signer(),
            default_custody_address(),
            engines.get_mut(&1).unwrap(),
        )
        .await;
        tokio::spawn(async move {
            mempool.run().await;
        });

        let oversized_fid = (1u64 << 32) + 1234;
        let cast = create_cast_add(oversized_fid, "oversized fid", None, None);
        for source in [MempoolSource::RPC, MempoolSource::Gossip] {
            let error = add_message_with_timeout(
                &mempool_tx,
                MempoolMessage::UserMessage(cast.clone()),
                source,
            )
            .await
            .unwrap_err();
            assert_eq!(error.code, "bad_request.validation_failure");
            assert!(error.message.contains("fid must fit in 32 bits"));
        }
        pull_message(&messages_request_tx, 1, None).await;

        // Storage lends go to shard 0
        for (from, to) in [(oversized_fid, 5678), (1234, oversized_fid)] {
            let lend = create_storage_lend(from, to, 1, StorageUnitType::UnitType2025, None, None);
            let error = add_message_with_timeout(
                &mempool_tx,
                MempoolMessage::UserMessage(lend),
                MempoolSource::RPC,
            )
            .await
            .unwrap_err();
            assert!(error.message.contains("fid must fit in 32 bits"));
        }
        pull_message(&messages_request_tx, 0, None).await;
    }

    #[tokio::test]
    async fn test_rpc_precheck_refuses_oversized_fids() {
        let (mut engines, _, _, mut mempool, _, _, _, _, _) = setup(None, true, 1).await;
        let f = register_with_gasless_key(engines.get_mut(&1).unwrap(), 1234).await;
        let rate_limits = mempool.rate_limits_for_rpc().unwrap();

        // V24 schedule: the refusal does not wait for the protocol feature.
        let cast = create_cast_add((1u64 << 32) + f.fid, "oversized fid", None, None);
        let error = rate_limits
            .charge_rpc_message(&cast, FarcasterNetwork::Mainnet)
            .unwrap_err();
        assert!(error.message.contains("fid must fit in 32 bits"));
    }

    async fn add_message_with_timeout(
        mempool_tx: &mpsc::Sender<MempoolRequest>,
        message: MempoolMessage,
        source: MempoolSource,
    ) -> Result<(), crate::core::error::HubError> {
        let (reply_tx, reply_rx) = oneshot::channel();
        mempool_tx
            .send(MempoolRequest::AddMessage(message, source, Some(reply_tx)))
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(2), reply_rx)
            .await
            .expect("mempool did not process the message")
            .expect("mempool dropped the reply; the mempool task has likely panicked")
    }

    #[tokio::test]
    async fn test_gossiped_message_signed_by_unregistered_key_is_rejected() {
        let (
            mut engines,
            _,
            _,
            mut mempool,
            mempool_tx,
            messages_request_tx,
            _shard_decision_tx,
            _block_decision_tx,
            _,
        ) = setup(None, false, 1).await;
        let engine = engines.get_mut(&1).unwrap();
        test_helper::register_user(1234, default_signer(), default_custody_address(), engine).await;
        tokio::spawn(async move {
            mempool.run().await;
        });

        let forged = create_cast_add(1234, "forged", None, Some(&generate_signer()));
        let error = add_gossiped_message(&mempool_tx, forged).await.unwrap_err();
        assert_eq!(error.code, "bad_request.validation_failure");

        let unregistered_fid = create_cast_add(4321, "no such fid", None, None);
        let error = add_gossiped_message(&mempool_tx, unregistered_fid)
            .await
            .unwrap_err();
        assert_eq!(error.code, "bad_request.validation_failure");
        pull_message(&messages_request_tx, 1, None).await;

        let genuine = create_cast_add(1234, "genuine", None, None);
        add_gossiped_message(&mempool_tx, genuine.clone())
            .await
            .unwrap();
        pull_message(
            &messages_request_tx,
            1,
            Some(MempoolMessage::UserMessage(genuine)),
        )
        .await;
    }

    #[tokio::test]
    async fn test_forged_gossip_does_not_consume_the_victims_rate_limit() {
        let (
            mut engines,
            _,
            _,
            mut mempool,
            mempool_tx,
            _messages_request_tx,
            _shard_decision_tx,
            _block_decision_tx,
            _,
        ) = setup(None, true, 1).await;
        let engine = engines.get_mut(&1).unwrap();
        let victim = 1234;
        test_helper::register_user(victim, default_signer(), default_custody_address(), engine)
            .await;
        let storage_allowance: u32 = engine
            .get_stores()
            .get_storage_limits(victim)
            .unwrap()
            .limits
            .iter()
            .map(|limit| limit.limit as u32)
            .sum();
        let hourly_quota = 100.max(storage_allowance / 10);
        tokio::spawn(async move {
            mempool.run().await;
        });

        let attacker_key = generate_signer();
        for i in 0..=hourly_quota {
            let forged = create_cast_add(victim, &format!("forged {i}"), None, Some(&attacker_key));
            let error = add_gossiped_message(&mempool_tx, forged).await.unwrap_err();
            assert_eq!(error.code, "bad_request.validation_failure");
        }

        let genuine = create_cast_add(victim, "genuine", None, None);
        add_gossiped_message(&mempool_tx, genuine).await.unwrap();
    }

    #[tokio::test]
    async fn test_forged_key_add_does_not_consume_the_victims_key_add_limit() {
        use alloy_signer_local::PrivateKeySigner;

        let (
            mut engines,
            _,
            _,
            mut mempool,
            mempool_tx,
            _messages_request_tx,
            _shard_decision_tx,
            _block_decision_tx,
            _,
        ) = setup(None, false, 1).await;
        let engine = engines.get_mut(&1).unwrap();
        let victim = 1234;
        let request_fid = 1235;
        let victim_custody = PrivateKeySigner::random();
        let app_custody = PrivateKeySigner::random();
        test_helper::register_user(
            victim,
            generate_signer(),
            victim_custody.address().as_slice().to_vec(),
            engine,
        )
        .await;
        test_helper::register_user(
            request_fid,
            generate_signer(),
            app_custody.address().as_slice().to_vec(),
            engine,
        )
        .await;
        tokio::spawn(async move {
            mempool.run().await;
        });

        let timestamp = messages_factory::farcaster_time();
        let key_add = |custody: &PrivateKeySigner| {
            messages_factory::keys::create_key_add(
                victim,
                custody,
                request_fid,
                &app_custody,
                &generate_signer(),
                vec![proto::MessageType::CastAdd],
                3600,
                1,
                timestamp + 1_000_000,
                Some(timestamp),
            )
        };

        let forged = key_add(&PrivateKeySigner::random());
        let error = add_gossiped_message(&mempool_tx, forged).await.unwrap_err();
        assert_eq!(error.code, "bad_request.validation_failure");

        add_gossiped_message(&mempool_tx, key_add(&victim_custody))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn test_full_shard_still_accepts_a_live_at_that_replaces_one_in_the_pool() {
        let mut mempool_config = mempool::Config::default();
        mempool_config.capacity_per_shard = 1;
        mempool_config.enable_rate_limits = false;
        let (
            mut engines,
            _,
            _,
            mut mempool,
            mempool_tx,
            messages_request_tx,
            _shard_decision_tx,
            _block_decision_tx,
            _,
        ) = setup_with_mempool_config(None, mempool_config, 1, FarcasterNetwork::Devnet).await;
        commit_event(
            engines.get_mut(&1).unwrap(),
            &default_storage_event(FID_FOR_TEST),
        )
        .await;
        tokio::spawn(async move {
            mempool.run().await;
        });

        let live_at = |url: &str, timestamp: u32| {
            MempoolMessage::UserMessage(create_user_data_add(
                FID_FOR_TEST,
                proto::UserDataType::LiveAt,
                &url.to_string(),
                Some(timestamp),
                None,
            ))
        };
        add_message_with_timeout(
            &mempool_tx,
            live_at("https://example.com/one", 10),
            MempoolSource::Local,
        )
        .await
        .unwrap();

        let newer = live_at("https://example.com/two", 11);
        add_message_with_timeout(&mempool_tx, newer.clone(), MempoolSource::Local)
            .await
            .unwrap();

        let error = add_message_with_timeout(
            &mempool_tx,
            MempoolMessage::UserMessage(create_cast_add(FID_FOR_TEST, "over capacity", None, None)),
            MempoolSource::Local,
        )
        .await
        .unwrap_err();
        assert_eq!(error.code, "unavailable");

        pull_message(&messages_request_tx, 1, Some(newer)).await;
    }

    struct GaslessKeyFixture {
        fid: u64,
        custody: alloy_signer_local::PrivateKeySigner,
        key: ed25519_dalek::SigningKey,
        timestamp: u32,
    }

    /// Registers `fid` with storage, an onchain signer (`default_signer`) and one gasless key
    /// merged the way a shard replays it from shard 0.
    async fn register_with_gasless_key(engine: &mut ShardEngine, fid: u64) -> GaslessKeyFixture {
        use alloy_signer_local::PrivateKeySigner;

        let custody = PrivateKeySigner::random();
        let app_custody = PrivateKeySigner::random();
        let request_fid = fid + 1;
        test_helper::register_user(
            fid,
            default_signer(),
            custody.address().as_slice().to_vec(),
            engine,
        )
        .await;
        test_helper::register_user(
            request_fid,
            generate_signer(),
            app_custody.address().as_slice().to_vec(),
            engine,
        )
        .await;

        let key = generate_signer();
        let timestamp = messages_factory::farcaster_time();
        let key_add = messages_factory::keys::create_key_add(
            fid,
            &custody,
            request_fid,
            &app_custody,
            &key,
            vec![proto::MessageType::CastAdd],
            3600,
            1,
            timestamp + 1_000_000,
            Some(timestamp),
        );
        test_helper::commit_block_events(
            engine,
            vec![&events_factory::create_merge_message_event(key_add, 1)],
        )
        .await;
        GaslessKeyFixture {
            fid,
            custody,
            key,
            timestamp,
        }
    }

    fn custody_key_remove(f: &GaslessKeyFixture, nonce: u32) -> proto::Message {
        messages_factory::keys::create_key_remove_custody(
            f.fid,
            &f.custody,
            &f.key,
            &f.key.verifying_key().to_bytes(),
            nonce,
            f.timestamp + 1_000_000,
            Some(f.timestamp + 1),
        )
    }

    #[tokio::test]
    async fn test_key_remove_is_not_blocked_by_an_exhausted_storage_quota() {
        let (
            mut engines,
            _,
            _,
            mut mempool,
            mempool_tx,
            _messages_request_tx,
            _shard_decision_tx,
            _block_decision_tx,
            _,
        ) = setup(None, true, 1).await;
        let engine = engines.get_mut(&1).unwrap();
        let f = register_with_gasless_key(engine, 1234).await;
        let storage_allowance: u32 = engine
            .get_stores()
            .get_storage_limits(f.fid)
            .unwrap()
            .limits
            .iter()
            .map(|limit| limit.limit as u32)
            .sum();
        let hourly_quota = 100.max(storage_allowance / 10);
        tokio::spawn(async move {
            mempool.run().await;
        });

        for i in 0..hourly_quota {
            let cast = create_cast_add(f.fid, &format!("cast {i}"), None, None);
            add_gossiped_message(&mempool_tx, cast).await.unwrap();
        }
        let over_quota = create_cast_add(f.fid, "over quota", None, None);
        let error = add_gossiped_message(&mempool_tx, over_quota)
            .await
            .unwrap_err();
        assert_eq!(error.code, "bad_request.rate_limited");

        add_gossiped_message(&mempool_tx, custody_key_remove(&f, 2))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn test_rpc_precheck_does_not_charge_key_remove_to_the_storage_quota() {
        let (mut engines, _, _, mut mempool, _, _, _, _, _) = setup(None, true, 1).await;
        let f = register_with_gasless_key(engines.get_mut(&1).unwrap(), 1234).await;
        let rate_limits = mempool.rate_limits_for_rpc().unwrap();

        while rate_limits.consume_for_fid(f.fid) {}
        let cast = create_cast_add(f.fid, "over quota", None, None);
        let error = rate_limits
            .charge_rpc_message(&cast, FarcasterNetwork::Devnet)
            .unwrap_err();
        assert_eq!(error.code, "bad_request.rate_limited");

        rate_limits
            .charge_rpc_message(&custody_key_remove(&f, 2), FarcasterNetwork::Devnet)
            .unwrap();
    }

    #[tokio::test]
    async fn test_key_remove_limit_is_per_key_and_authorization() {
        let (
            mut engines,
            _,
            _,
            mut mempool,
            mempool_tx,
            _messages_request_tx,
            _shard_decision_tx,
            _block_decision_tx,
            _,
        ) = setup(None, false, 1).await;
        let f = register_with_gasless_key(engines.get_mut(&1).unwrap(), 1234).await;
        tokio::spawn(async move {
            mempool.run().await;
        });

        let self_revoke = |nonce| {
            messages_factory::keys::create_key_remove_self_revoke(
                f.fid,
                &f.key,
                nonce,
                f.timestamp + 1_000_000,
                Some(f.timestamp + 1),
            )
        };
        for nonce in 1..=mempool::KEY_REMOVE_RATE_LIMIT_PER_MINUTE {
            add_gossiped_message(&mempool_tx, self_revoke(nonce))
                .await
                .unwrap();
        }
        let error = add_gossiped_message(
            &mempool_tx,
            self_revoke(mempool::KEY_REMOVE_RATE_LIMIT_PER_MINUTE + 1),
        )
        .await
        .unwrap_err();
        assert_eq!(error.code, "bad_request.rate_limited");

        add_gossiped_message(&mempool_tx, custody_key_remove(&f, 2))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn test_full_shard_does_not_block_other_shards_or_onchain_events() {
        let mut mempool_config = mempool::Config::default();
        mempool_config.capacity_per_shard = 1;
        mempool_config.enable_rate_limits = false;
        let (
            _,
            _,
            _,
            mut mempool,
            mempool_tx,
            _messages_request_tx,
            _shard_decision_tx,
            _block_decision_tx,
            _,
        ) = setup_with_mempool_config(None, mempool_config, 2, FarcasterNetwork::Devnet).await;
        tokio::spawn(async move {
            mempool.run().await;
        });

        let router = ShardRouter {};
        let fid_on_shard = |shard: u32| {
            (1..)
                .find(|fid| router.route_fid(*fid, 2) == shard)
                .unwrap()
        };
        let shard1_fid = fid_on_shard(1);
        let shard2_fid = fid_on_shard(2);

        let user_message = |fid: u64, text: &str| {
            MempoolMessage::UserMessage(create_cast_add(fid, text, None, None))
        };
        add_message_with_timeout(
            &mempool_tx,
            user_message(shard1_fid, "fills shard 1"),
            MempoolSource::Local,
        )
        .await
        .unwrap();

        add_message_with_timeout(
            &mempool_tx,
            user_message(shard2_fid, "shard 2"),
            MempoolSource::Local,
        )
        .await
        .unwrap();

        let error = add_message_with_timeout(
            &mempool_tx,
            user_message(shard1_fid, "over capacity"),
            MempoolSource::Local,
        )
        .await
        .unwrap_err();
        assert_eq!(error.code, "unavailable");

        let rent = events_factory::create_rent_event(
            shard1_fid,
            10,
            StorageUnitType::UnitType2025,
            false,
            FarcasterNetwork::Devnet,
        );
        add_message_with_timeout(
            &mempool_tx,
            MempoolMessage::OnchainEvent(rent),
            MempoolSource::Local,
        )
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn test_read_node_checks_gossiped_signers() {
        let (mut engine, _dir) = test_helper::new_engine().await;
        test_helper::register_user(
            1234,
            default_signer(),
            default_custody_address(),
            &mut engine,
        )
        .await;
        let (block_engine, _) = block_engine_test_helpers::setup();
        let (mempool_tx, mempool_rx) = mpsc::channel(100);
        let mut read_node_mempool = mempool::ReadNodeMempool::new(
            mempool_rx,
            1,
            HashMap::from([(1, engine.get_stores())]),
            block_engine.stores(),
            mpsc::channel(100).0,
            test_helper::statsd_client(),
            FarcasterNetwork::Devnet,
        );
        tokio::spawn(async move { read_node_mempool.run().await });

        let forged = create_cast_add(1234, "forged", None, Some(&generate_signer()));
        let error = add_gossiped_message(&mempool_tx, forged).await.unwrap_err();
        assert_eq!(error.code, "bad_request.validation_failure");

        let genuine = create_cast_add(1234, "genuine", None, None);
        add_gossiped_message(&mempool_tx, genuine).await.unwrap();

        let merged = create_cast_add(1234, "merged", None, None);
        test_helper::commit_message(&mut engine, &merged).await;
        let error = add_gossiped_message(&mempool_tx, merged).await.unwrap_err();
        assert_eq!(error.code, "bad_request.duplicate");

        // Only gossip is checked here; RPC submissions were already simulated by the server.
        let (reply_tx, reply_rx) = oneshot::channel();
        let forged = create_cast_add(1234, "forged over rpc", None, Some(&generate_signer()));
        mempool_tx
            .send(MempoolRequest::AddMessage(
                MempoolMessage::UserMessage(forged),
                MempoolSource::RPC,
                Some(reply_tx),
            ))
            .await
            .unwrap();
        assert_eq!(reply_rx.await.unwrap(), Ok(()));
    }

    #[test]
    fn test_mempool_key_does_not_panic_without_data() {
        use crate::mempool::mempool::MessageMempoolExt;

        let mut message = create_cast_add(1234, "no data", None, None);
        message.data = None;
        let key = message.mempool_key();
        assert_eq!(key.identity(), message.hex_hash());
    }

    /// Gives `fid` 1,400 units on top of its registration unit (4,203 reactions under the
    /// test limits), fills `stored` reactions, and returns the lend that drops its cap to
    /// zero without touching what is stored.
    async fn register_with_reactions(engine: &mut ShardEngine, fid: u64, stored: u32) -> u64 {
        test_helper::register_user(fid, default_signer(), default_custody_address(), engine).await;
        let now = crate::utils::factory::time::current_timestamp();
        commit_event(
            engine,
            &events_factory::create_rent_event_with_timestamp(fid, 1_400, now),
        )
        .await;
        test_helper::fill_reactions(engine, fid, stored, &FarcasterTime::current()).await;
        1_401
    }

    fn trigger_reaction(fid: u64) -> proto::Message {
        test_helper::numbered_reaction(fid, u64::MAX, crate::utils::factory::time::farcaster_time())
    }

    #[tokio::test]
    async fn test_prune_sweep_limit_applies_only_before_bounded_sweeps() {
        let (mut engines, _, _, _, _, _, _, _, _) = setup(None, false, 1).await;
        let engine = engines.get_mut(&1).unwrap();
        let over = FID_FOR_TEST;
        let at_limit = FID_FOR_TEST + 1;
        let now = FarcasterTime::current();
        let units = register_with_reactions(engine, over, 4_096).await;
        register_with_reactions(engine, at_limit, 4_095).await;
        test_helper::lend_storage(engine, over, at_limit + 1, units, 1, &now).await;
        test_helper::lend_storage(engine, at_limit, at_limit + 1, units, 2, &now).await;
        let stores = engine.get_stores();

        // The trigger counts itself: 4,096 stored + 1 over a zero cap is one past the limit.
        assert_eq!(
            mempool::prune_sweep_over_limit(&stores, &trigger_reaction(over), EngineVersion::V23),
            Some(4_097)
        );
        assert_eq!(
            mempool::prune_sweep_over_limit(
                &stores,
                &trigger_reaction(at_limit),
                EngineVersion::V23
            ),
            None
        );
        assert_eq!(
            mempool::prune_sweep_over_limit(&stores, &trigger_reaction(over), EngineVersion::V24),
            None
        );
    }

    #[tokio::test]
    async fn test_large_prune_is_admitted_once_sweeps_are_bounded() {
        let (mut engines, _, _, mut mempool, _, _, _, _, _) =
            setup_for_network(None, false, 1, FarcasterNetwork::Devnet).await;
        let engine = engines.get_mut(&1).unwrap();
        let units = register_with_reactions(engine, FID_FOR_TEST, 4_096).await;
        test_helper::lend_storage(
            engine,
            FID_FOR_TEST,
            FID_FOR_TEST + 1,
            units,
            1,
            &FarcasterTime::current(),
        )
        .await;

        assert!(mempool
            .message_is_valid(
                1,
                &MempoolMessage::UserMessage(trigger_reaction(FID_FOR_TEST)),
                true
            )
            .is_ok());
    }

    fn lend_event(from_fid: u64, to_fid: u64, units: u64, seqnum: u64) -> MempoolMessage {
        let now = FarcasterTime::current();
        let lend = crate::utils::factory::messages_factory::storage_lend::create_storage_lend(
            from_fid,
            to_fid,
            units,
            proto::StorageUnitType::UnitType2025,
            Some(now.to_u64() as u32 - 60),
            None,
        );
        MempoolMessage::BlockEvent {
            for_shard: 1,
            message: events_factory::create_merge_message_event_at(lend, seqnum, now.to_u64()),
        }
    }

    /// Registers `fid` with `stored` reactions and lends all of its storage away, so its next
    /// reaction prunes `stored + 1 - 0` messages.
    async fn register_over_cap(engine: &mut ShardEngine, fid: u64, stored: u32, seqnum: u64) {
        let units = register_with_reactions(engine, fid, stored).await;
        test_helper::lend_storage(
            engine,
            fid,
            fid + 1_000,
            units,
            seqnum,
            &FarcasterTime::current(),
        )
        .await;
    }

    fn fids(messages: &[MempoolMessage]) -> Vec<u64> {
        messages.iter().map(|message| message.fid()).collect()
    }

    #[tokio::test]
    async fn test_proposal_prune_sweeps_share_one_budget_before_bounded_sweeps() {
        let (mut engines, _, _, _, _, _, _, _, _) = setup(None, false, 1).await;
        let engine = engines.get_mut(&1).unwrap();
        let (first, second, under) = (FID_FOR_TEST, FID_FOR_TEST + 1, FID_FOR_TEST + 2);
        register_over_cap(engine, first, 3_000, 1).await;
        register_over_cap(engine, second, 3_000, 2).await;
        register_with_reactions(engine, under, 10).await;
        let stores = engine.get_stores();
        let pulled = || {
            vec![
                MempoolMessage::UserMessage(trigger_reaction(first)),
                MempoolMessage::UserMessage(trigger_reaction(second)),
                MempoolMessage::UserMessage(trigger_reaction(under)),
            ]
        };

        // 3,001 + 3,001 is over the 4,096 budget, so the second sweep waits for a later block.
        let (proposed, deferred) =
            mempool::defer_excess_prune_sweeps(&stores, pulled(), EngineVersion::V23);
        assert_eq!(fids(&proposed), vec![first, under]);
        assert_eq!(fids(&deferred), vec![second]);

        let (proposed, deferred) =
            mempool::defer_excess_prune_sweeps(&stores, pulled(), EngineVersion::V24);
        assert_eq!(fids(&proposed), vec![first, second, under]);
        assert!(deferred.is_empty());
    }

    #[tokio::test]
    async fn test_messages_from_one_fid_share_its_prune_sweep_estimate() {
        let (mut engines, _, _, _, _, _, _, _, _) = setup(None, false, 1).await;
        let engine = engines.get_mut(&1).unwrap();
        let (heavy, near_cap) = (FID_FOR_TEST, FID_FOR_TEST + 1);
        // 4,095 stored over a zero cap: the next reaction's sweep takes the whole budget.
        register_over_cap(engine, heavy, 4_095, 1).await;
        let units = register_with_reactions(engine, near_cap, 0).await;
        test_helper::lend_storage(
            engine,
            near_cap,
            near_cap + 1_000,
            units - 1,
            2,
            &FarcasterTime::current(),
        )
        .await;
        let (_, max) = engine
            .get_stores()
            .get_usage(
                near_cap,
                proto::MessageType::ReactionAdd,
                &mut crate::storage::db::RocksDbTransactionBatch::new(),
            )
            .unwrap();
        test_helper::fill_reactions(engine, near_cap, max - 1, &FarcasterTime::current()).await;
        let stores = engine.get_stores();
        let now = crate::utils::factory::time::farcaster_time();
        let pulled = vec![
            MempoolMessage::UserMessage(trigger_reaction(heavy)),
            MempoolMessage::UserMessage(test_helper::numbered_reaction(near_cap, u64::MAX, now)),
            MempoolMessage::UserMessage(test_helper::numbered_reaction(
                near_cap,
                u64::MAX - 1,
                now,
            )),
        ];

        // Each of near_cap's reactions alone fits under its cap, but merging both prunes one.
        let (proposed, deferred) =
            mempool::defer_excess_prune_sweeps(&stores, pulled, EngineVersion::V23);
        assert_eq!(fids(&proposed), vec![heavy, near_cap]);
        assert_eq!(fids(&deferred), vec![near_cap]);
    }

    #[tokio::test]
    async fn test_prunable_messages_wait_for_a_storage_lend_in_the_same_proposal() {
        let (mut engines, _, _, _, _, _, _, _, _) = setup(None, false, 1).await;
        let engine = engines.get_mut(&1).unwrap();
        let (lender, borrower, other) = (FID_FOR_TEST, FID_FOR_TEST + 1, FID_FOR_TEST + 2);
        let units = register_with_reactions(engine, lender, 3_000).await;
        register_with_reactions(engine, borrower, 10).await;
        register_with_reactions(engine, other, 10).await;
        let stores = engine.get_stores();
        let lend = lend_event(lender, borrower, units, 1);
        let pulled = vec![
            lend.clone(),
            MempoolMessage::UserMessage(trigger_reaction(lender)),
            MempoolMessage::UserMessage(trigger_reaction(borrower)),
            MempoolMessage::UserMessage(trigger_reaction(other)),
        ];

        // Committed state shows no sweep for the lender, but the lend drops its cap to zero.
        let (proposed, deferred) =
            mempool::defer_excess_prune_sweeps(&stores, pulled, EngineVersion::V23);
        assert_eq!(fids(&proposed), vec![lender, other]);
        assert_eq!(proposed[0], lend);
        assert_eq!(fids(&deferred), vec![lender, borrower]);
    }

    #[tokio::test]
    async fn test_deferred_prune_sweeps_are_proposed_in_a_later_block() {
        let (mut engines, _, _, mut mempool, _, _, _, _, _) = setup(None, false, 1).await;
        let engine = engines.get_mut(&1).unwrap();
        let (first, second) = (FID_FOR_TEST, FID_FOR_TEST + 1);
        register_over_cap(engine, first, 3_000, 1).await;
        register_over_cap(engine, second, 3_000, 2).await;
        for fid in [first, second] {
            mempool
                .insert(
                    MempoolMessage::UserMessage(trigger_reaction(fid)),
                    MempoolSource::Local,
                )
                .await
                .unwrap();
        }

        let block_one = mempool.take_messages(1, 10, EngineVersion::V23);
        let block_two = mempool.take_messages(1, 10, EngineVersion::V23);
        let block_three = mempool.take_messages(1, 10, EngineVersion::V23);
        assert_eq!(block_one.len(), 1);
        assert_eq!(block_two.len(), 1);
        assert_ne!(block_one[0].fid(), block_two[0].fid());
        assert!(block_three.is_empty());
    }
}
