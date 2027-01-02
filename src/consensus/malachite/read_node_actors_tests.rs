#[cfg(test)]
mod tests {

    use std::time::Duration;

    use crate::consensus::consensus::{Config, SystemMessage, ValidatorSetConfig};
    use crate::consensus::malachite::network_connector::MalachiteNetworkEvent;
    use crate::consensus::malachite::spawn_read_node::MalachiteReadNodeActors;
    use crate::consensus::read_validator::Engine;
    use crate::core::types::{Address, SnapchainValidatorContext};
    use crate::network::gossip::GossipEvent;
    use crate::proto::{
        self, sync_response::SyncResponse, Commits, Height, ShardChunk, StatusMessage,
    };
    use crate::storage::store::engine::ShardEngine;
    use crate::storage::store::test_helper::{
        self, commit_event, default_storage_event, new_engine_with_options, sign_chunk,
        EngineOptions, FID_FOR_TEST,
    };
    use bytes::Bytes;
    use informalsystems_malachitebft_metrics::SharedRegistry;
    use informalsystems_malachitebft_network::{Channel, PeerIdExt};
    use informalsystems_malachitebft_sync::{Behaviour, PeerId, RawMessage, Request};
    use libp2p::identity::ed25519::Keypair;
    use prost::Message;
    use tokio::sync::mpsc;

    async fn setup(
        num_already_decided_blocks: u64,
    ) -> (
        ShardEngine,
        ShardEngine,
        mpsc::Receiver<GossipEvent<SnapchainValidatorContext>>,
        mpsc::Receiver<SystemMessage>,
        MalachiteReadNodeActors,
        Keypair,
    ) {
        let proposer_keypair = Keypair::generate();
        let (mut proposer_engine, _) = test_helper::new_engine().await;
        let (mut read_node_engine, _) = test_helper::new_engine().await;
        for _ in 0..num_already_decided_blocks {
            let shard_chunk = commit_shard_chunk(&mut proposer_engine, &proposer_keypair).await;
            read_node_engine.commit_shard_chunk(&shard_chunk).await;
        }
        let read_keypair = Keypair::generate();
        let (gossip_tx, gossip_rx) = mpsc::channel(100);
        let (system_tx, system_rx) = mpsc::channel(100);
        let shard_id = read_node_engine.shard_id();

        let proposer_address = Address(proposer_keypair.public().to_bytes());

        let validator_set_config = ValidatorSetConfig {
            effective_at: 0,
            validator_public_keys: vec![proposer_address.to_hex()],
            shard_ids: vec![read_node_engine.shard_id()],
        };

        let config = Config::default().with(vec![shard_id], vec![validator_set_config]);

        let (read_node_engine_clone, _) = new_engine_with_options(EngineOptions {
            db: Some(read_node_engine.db.clone()),
            ..Default::default()
        })
        .await;
        let read_node_actors = MalachiteReadNodeActors::create_and_start(
            SnapchainValidatorContext::new(read_keypair),
            Engine::ShardEngine(read_node_engine_clone),
            libp2p::PeerId::random(),
            gossip_tx,
            system_tx,
            SharedRegistry::global(),
            shard_id,
            test_helper::statsd_client(),
            config,
        )
        .await
        .unwrap();
        (
            proposer_engine,
            read_node_engine,
            gossip_rx,
            system_rx,
            read_node_actors,
            proposer_keypair,
        )
    }

    async fn assert_height_on_status(
        gossip_rx: &mut mpsc::Receiver<GossipEvent<SnapchainValidatorContext>>,
        expected_height: Height,
    ) {
        wait_for_status().await;
        let gossip_msg = gossip_rx.recv().await.unwrap();
        match gossip_msg {
            GossipEvent::BroadcastStatus(status) => {
                assert_eq!(status.height, expected_height);
            }
            _ => panic!("Unexpected gossip message"),
        }
    }

    async fn process_shard_chunk(actors: &MalachiteReadNodeActors, shard_chunk: &ShardChunk) {
        let decided_value = proto::DecidedValue {
            value: Some(proto::decided_value::Value::Shard(shard_chunk.clone())),
        };

        actors.cast_decided_value(decided_value).unwrap();
        wait_for_block().await;
    }

    async fn commit_shard_chunk(
        engine: &mut ShardEngine,
        proposer_keypair: &Keypair,
    ) -> ShardChunk {
        let shard_chunk = commit_event(engine, &default_storage_event(FID_FOR_TEST)).await;
        sign_chunk(proposer_keypair, shard_chunk).await
    }

    async fn wait_for_block() {
        tokio::time::sleep(Duration::from_millis(10)).await
    }

    async fn wait_for_status() {
        tokio::time::sleep(Duration::from_secs(6)).await
    }

    #[tokio::test]
    async fn test_process_decided_value() {
        let (
            mut proposer_engine,
            read_node_engine,
            mut gossip_rx,
            _system_rx,
            actors,
            proposed_keypair,
        ) = setup(0).await;

        let shard_chunk = commit_shard_chunk(&mut proposer_engine, &proposed_keypair).await;
        process_shard_chunk(&actors, &shard_chunk).await;
        assert_eq!(
            read_node_engine.get_confirmed_height(),
            shard_chunk.header.as_ref().unwrap().height.unwrap()
        );

        assert_height_on_status(
            &mut gossip_rx,
            shard_chunk.header.as_ref().unwrap().height.unwrap(),
        )
        .await;
    }

    #[tokio::test]
    async fn test_out_of_order_decided_values() {
        let (
            mut proposer_engine,
            read_node_engine,
            _gossip_rx,
            _system_rx,
            actors,
            proposer_keypair,
        ) = setup(0).await;

        let shard_chunk1 = commit_shard_chunk(&mut proposer_engine, &proposer_keypair).await;
        let shard_chunk2 = commit_shard_chunk(&mut proposer_engine, &proposer_keypair).await;
        let shard_chunk3 = commit_shard_chunk(&mut proposer_engine, &proposer_keypair).await;

        process_shard_chunk(&actors, &shard_chunk3).await;
        assert_eq!(
            read_node_engine.get_confirmed_height(),
            Height {
                shard_index: read_node_engine.shard_id(),
                block_number: 0
            }
        );

        process_shard_chunk(&actors, &shard_chunk2).await;
        assert_eq!(
            read_node_engine.get_confirmed_height(),
            Height {
                shard_index: read_node_engine.shard_id(),
                block_number: 0
            }
        );

        process_shard_chunk(&actors, &shard_chunk1).await;
        assert_eq!(
            read_node_engine.get_confirmed_height(),
            shard_chunk3.header.as_ref().unwrap().height.unwrap()
        );
    }

    #[tokio::test]
    async fn test_startup_with_already_decided_blocks() {
        let num_initial_blocks = 3;
        let (
            mut proposer_engine,
            read_node_engine,
            mut gossip_rx,
            _system_rx,
            actors,
            proposer_keypair,
        ) = setup(num_initial_blocks).await;

        let start_height = Height {
            shard_index: read_node_engine.shard_id(),
            block_number: num_initial_blocks,
        };

        assert_eq!(read_node_engine.get_confirmed_height(), start_height);
        assert_height_on_status(&mut gossip_rx, start_height).await;

        let shard_chunk4 = commit_shard_chunk(&mut proposer_engine, &proposer_keypair).await;
        process_shard_chunk(&actors, &shard_chunk4).await;
        assert_eq!(
            read_node_engine.get_confirmed_height(),
            start_height.increment()
        );
    }

    #[tokio::test]
    async fn test_block_with_height_too_low() {
        let (
            mut proposer_engine,
            read_node_engine,
            _gossip_rx,
            _system_rx,
            actors,
            proposer_keypair,
        ) = setup(0).await;

        let shard_chunk1 = commit_shard_chunk(&mut proposer_engine, &proposer_keypair).await;
        process_shard_chunk(&actors, &shard_chunk1).await;
        assert_eq!(
            read_node_engine.get_confirmed_height(),
            shard_chunk1.header.as_ref().unwrap().height.unwrap()
        );

        let shard_chunk2 = commit_shard_chunk(&mut proposer_engine, &proposer_keypair).await;
        process_shard_chunk(&actors, &shard_chunk2).await;
        assert_eq!(
            read_node_engine.get_confirmed_height(),
            shard_chunk2.header.as_ref().unwrap().height.unwrap()
        );

        // This shard chunk is just dropped
        process_shard_chunk(&actors, &shard_chunk1).await;
        assert_eq!(
            read_node_engine.get_confirmed_height(),
            shard_chunk2.header.as_ref().unwrap().height.unwrap()
        );

        let shard_chunk3 = commit_shard_chunk(&mut proposer_engine, &proposer_keypair).await;
        process_shard_chunk(&actors, &shard_chunk3).await;
        assert_eq!(
            read_node_engine.get_confirmed_height(),
            shard_chunk3.header.as_ref().unwrap().height.unwrap()
        );
    }

    #[tokio::test]
    async fn test_send_sync_request() {
        let (
            _proposer_engine,
            read_node_engine,
            mut gossip_rx,
            _system_rx,
            actors,
            _proposer_keypair,
        ) = setup(0).await;

        let peer = PeerId::from_libp2p(&libp2p::PeerId::random());

        actors
            .cast_network_event(MalachiteNetworkEvent::PeerConnected(peer))
            .unwrap();

        actors
            .cast_network_event(MalachiteNetworkEvent::Message(
                Channel::Sync,
                peer,
                Bytes::from(
                    (StatusMessage {
                        peer_id: peer.to_libp2p().to_bytes(),
                        height: Some(Height {
                            shard_index: read_node_engine.shard_id(),
                            block_number: 10,
                        }),
                        min_height: Some(Height {
                            shard_index: read_node_engine.shard_id(),
                            block_number: 1,
                        }),
                    })
                    .encode_to_vec(),
                ),
            ))
            .unwrap();

        tokio::time::sleep(Duration::from_secs(1)).await;

        // Show that we send a sync request when we're behind a peer
        match gossip_rx.recv().await.unwrap() {
            GossipEvent::SyncRequest(peer_id, request, _sender) => {
                assert_eq!(peer_id, peer);
                match request {
                    informalsystems_malachitebft_sync::Request::ValueRequest(value_request) => {
                        assert_eq!(
                            value_request.height,
                            read_node_engine.get_confirmed_height().increment()
                        );
                    }
                    _ => panic!("Expected value request"),
                }
            }
            _ => {
                panic!("Expected sync request")
            }
        };
    }

    fn send_peer_status(actors: &MalachiteReadNodeActors, peer: PeerId, shard_index: u32) {
        let height = |block_number| {
            Some(Height {
                shard_index,
                block_number,
            })
        };
        let status = StatusMessage {
            peer_id: peer.to_libp2p().to_bytes(),
            height: height(10),
            min_height: height(1),
        };
        actors
            .cast_network_event(MalachiteNetworkEvent::Message(
                Channel::Sync,
                peer,
                Bytes::from(status.encode_to_vec()),
            ))
            .unwrap();
    }

    /// Answers the next value request with `response` and returns the height that was requested.
    /// Panics if no request is sent within a second, which is less than the request timeout.
    async fn answer_next_request(
        gossip_rx: &mut mpsc::Receiver<GossipEvent<SnapchainValidatorContext>>,
        actors: &MalachiteReadNodeActors,
        behaviour: &mut Behaviour,
        response: Option<SyncResponse>,
    ) -> Height {
        let (peer, request, reply_tx) = tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                if let GossipEvent::SyncRequest(peer, request, reply_tx) =
                    gossip_rx.recv().await.unwrap()
                {
                    return (peer, request, reply_tx);
                }
            }
        })
        .await
        .expect("no sync request was sent");
        let Request::ValueRequest(request) = request else {
            panic!("Expected value request");
        };

        let request_id = behaviour.send_request(peer.to_libp2p(), Bytes::new());
        reply_tx.send(request_id).unwrap();
        if let Some(response) = response {
            let body = proto::SyncResponse {
                sync_response: Some(response),
            };
            actors
                .cast_network_event(MalachiteNetworkEvent::Sync(RawMessage::Response {
                    request_id,
                    peer,
                    body: Bytes::from(body.encode_to_vec()),
                }))
                .unwrap();
        }
        request.height
    }

    fn value_response(height: Height, full_value: Vec<u8>, commits: Commits) -> SyncResponse {
        SyncResponse::Value(proto::SyncValueResponse {
            height: Some(height),
            full_value,
            commits: Some(commits),
        })
    }

    #[tokio::test]
    async fn test_unusable_sync_response_is_requested_again() {
        let (mut proposer_engine, read_node_engine, mut gossip_rx, _system_rx, actors, keypair) =
            setup(0).await;
        let chunk = commit_shard_chunk(&mut proposer_engine, &keypair).await;
        let commits = chunk.commits.clone().unwrap();
        let wanted = chunk.header.as_ref().unwrap().height.unwrap();
        let other = Height {
            block_number: wanted.block_number + 5,
            ..wanted
        };

        let peer = PeerId::from_libp2p(&libp2p::PeerId::random());
        let mut behaviour = Behaviour::default();
        actors
            .cast_network_event(MalachiteNetworkEvent::PeerConnected(peer))
            .unwrap();

        let unusable = [
            // A different height than requested
            value_response(other, vec![], commits.clone()),
            // A different kind of response than requested
            SyncResponse::VoteSet(proto::SyncVoteSetResponse {
                height: Some(wanted),
                ..Default::default()
            }),
            // The requested height, with a value that does not decode
            value_response(wanted, vec![0xff], commits.clone()),
            // The requested height, with a value that is not valid
            value_response(wanted, vec![], commits.clone()),
        ];
        for response in unusable {
            send_peer_status(&actors, peer, wanted.shard_index);
            let requested =
                answer_next_request(&mut gossip_rx, &actors, &mut behaviour, Some(response)).await;
            assert_eq!(requested, wanted);
        }

        // The matching response is committed, and the next height is requested
        send_peer_status(&actors, peer, wanted.shard_index);
        let response = value_response(wanted, chunk.encode_to_vec(), commits);
        let requested =
            answer_next_request(&mut gossip_rx, &actors, &mut behaviour, Some(response)).await;
        assert_eq!(requested, wanted);
        let requested = answer_next_request(&mut gossip_rx, &actors, &mut behaviour, None).await;
        assert_eq!(requested, wanted.increment());
        assert_eq!(read_node_engine.get_confirmed_height(), wanted);
    }

    #[tokio::test]
    async fn test_sync_response_after_its_timeout_is_still_used() {
        let (mut proposer_engine, read_node_engine, _gossip_rx, _system_rx, actors, keypair) =
            setup(0).await;
        let chunk = commit_shard_chunk(&mut proposer_engine, &keypair).await;
        let height = chunk.header.as_ref().unwrap().height.unwrap();
        let commits = chunk.commits.clone().unwrap();

        // The node has no open request with this id, as after a timeout
        let peer = PeerId::from_libp2p(&libp2p::PeerId::random());
        let request_id = Behaviour::default().send_request(peer.to_libp2p(), Bytes::new());
        let body = proto::SyncResponse {
            sync_response: Some(value_response(height, chunk.encode_to_vec(), commits)),
        };
        actors
            .cast_network_event(MalachiteNetworkEvent::Sync(RawMessage::Response {
                request_id,
                peer,
                body: Bytes::from(body.encode_to_vec()),
            }))
            .unwrap();
        wait_for_block().await;
        assert_eq!(read_node_engine.get_confirmed_height(), height);
    }
}
