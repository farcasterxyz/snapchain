use crate::consensus::consensus::SystemMessage;
use crate::consensus::malachite::network_connector::MalachiteNetworkEvent;
use crate::core::error::HubError;
use crate::core::types::{Height, SnapchainValidatorContext};
use crate::core::util::shard_chunk_hash;
use crate::mempool::mempool::{MempoolRequest, MempoolSource};
use crate::network::gossip::{
    gossip_message_id, mempool_verdict, route_gossip_message, screen_gossip_message,
    submit_gossiped_mempool_message, Config, GossipEvent, GossipRoute, GossipTopicKind,
    SnapchainGossip, CONSENSUS_TOPIC, CONTACT_INFO, MAX_MEMPOOL_GOSSIP_BYTES,
    MAX_SMALL_GOSSIP_BYTES, MEMPOOL_TOPIC,
};
use crate::proto::{
    full_proposal, FarcasterNetwork, FullProposal, Message, MessageData, ShardChunk, ShardHeader,
};
use crate::storage::store::mempool_poller::MempoolMessage;
use crate::storage::store::test_helper::statsd_client;
use crate::utils::factory::messages_factory;
use informalsystems_malachitebft_network::{Channel, PeerId as MalachitePeerId, PeerIdExt};
use libp2p::gossipsub::MessageAcceptance;
use libp2p::identity::ed25519::Keypair;
use prost::Message as _;
use serial_test::serial;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::{select, time};

const HOST_FOR_TEST: &str = "127.0.0.1";
const BASE_PORT_FOR_TEST: u32 = 9382;

/// Re-publishes `message` on `publisher_tx` every 200ms, polling `receiver` for
/// a matching `SystemMessage::Mempool(...)` delivery, and returns `true` as
/// soon as one arrives (or `false` once `deadline` elapses). Breaks the
/// publisher loop early if the gossip event channel closes — without that, a
/// dead gossip task would burn the full deadline before failing.
///
/// Repeat sends are safe: gossipsub message-id dedup ensures the receiver sees
/// each unique payload at most once. This is the right shape for tests where
/// the publisher hasn't yet formed a mesh with subscribed peers — the first
/// few `publish` calls can return `InsufficientPeers` and are only warn-logged
/// and dropped by `SnapchainGossip::publish`.
async fn publish_until_received(
    publisher_tx: mpsc::Sender<GossipEvent<SnapchainValidatorContext>>,
    receiver: &mut mpsc::Receiver<SystemMessage>,
    message: Message,
    deadline: Duration,
) -> bool {
    let expected_hash = message.hash.clone();

    let cast_for_publisher = message;
    let publisher = tokio::spawn(async move {
        loop {
            if publisher_tx
                .send(GossipEvent::BroadcastMempoolMessage(
                    MempoolMessage::UserMessage(cast_for_publisher.clone()),
                ))
                .await
                .is_err()
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    });

    let end = tokio::time::Instant::now() + deadline;
    let received = loop {
        if tokio::time::Instant::now() >= end {
            break false;
        }
        match tokio::time::timeout(Duration::from_millis(200), receiver.recv()).await {
            Ok(Some(SystemMessage::Mempool(MempoolRequest::AddMessage(
                MempoolMessage::UserMessage(msg),
                MempoolSource::Gossip,
                _,
            )))) if msg.hash == expected_hash => break true,
            _ => {}
        }
    };

    publisher.abort();
    received
}

/// Stands in for a node's mempool: answers every gossiped mempool message, failing the ones
/// whose hash is in `rejected` as invalid and accepting the rest.
fn spawn_mempool_verdicts(mut system_rx: mpsc::Receiver<SystemMessage>, rejected: Vec<Vec<u8>>) {
    tokio::spawn(async move {
        while let Some(message) = system_rx.recv().await {
            if let SystemMessage::Mempool(MempoolRequest::AddMessage(
                MempoolMessage::UserMessage(message),
                _,
                Some(reply),
            )) = message
            {
                let verdict = if rejected.contains(&message.hash) {
                    Err(HubError::validation_failure("rejected by test"))
                } else {
                    Ok(())
                };
                let _ = reply.send(verdict);
            }
        }
    });
}

/// Like [`spawn_mempool_verdicts`] accepting everything, until `stop` fires; then it drops
/// `system_rx`, closing the node's channel.
fn spawn_mempool_verdicts_until(
    mut system_rx: mpsc::Receiver<SystemMessage>,
    mut stop: tokio::sync::oneshot::Receiver<()>,
) {
    tokio::spawn(async move {
        loop {
            select! {
                _ = &mut stop => return,
                message = system_rx.recv() => match message {
                    Some(SystemMessage::Mempool(MempoolRequest::AddMessage(_, _, Some(reply)))) => {
                        let _ = reply.send(Ok(()));
                    }
                    Some(_) => {}
                    None => return,
                },
            }
        }
    });
}

async fn wait_for_message(
    system_rx: &mut mpsc::Receiver<SystemMessage>,
    expected_message: Message,
) -> u32 {
    let deadline = time::Instant::now() + Duration::from_secs(2);
    let mut receive_counts = 0;
    loop {
        let timeout = time::sleep_until(deadline);
        select! {
            received = system_rx.recv()  => {
                match received {
                    Some(SystemMessage::Mempool(msg))  => {
                        match msg {
                            MempoolRequest::AddMessage(MempoolMessage::UserMessage(actual_message), source, _) => {
                                receive_counts += 1;
                                assert_eq!(actual_message.hash, expected_message.hash);
                                assert_eq!(actual_message.data.is_some(), true);
                                match &expected_message.data {
                                    Some(msg_data) => {
                                        assert_eq!(msg_data, &actual_message.data.unwrap());
                                    },
                                    None => {
                                        let msg_data = MessageData::decode(actual_message.data_bytes.as_ref().unwrap().as_slice()).unwrap();
                                        assert_eq!(msg_data, actual_message.data.unwrap());
                                    }
                                }
                                assert_eq!(source, MempoolSource::Gossip);
                            },
                            _ => {
                                panic!("Received unexpected message");
                            },
                        }
                    },
                    _ => {},
                }
            }
            _ = timeout => {
                break;
            }
        }
    }

    return receive_counts;
}

#[tokio::test]
#[serial]
async fn test_gossip_communication() {
    // Create two keypairs for our test nodes
    let keypair1 = Keypair::generate();
    let keypair2 = Keypair::generate();
    let keypair3 = Keypair::generate();

    // Create configs with different ports
    let node1_addr = format!("/ip4/{HOST_FOR_TEST}/udp/{BASE_PORT_FOR_TEST}/quic-v1");

    let node2_port = BASE_PORT_FOR_TEST + 1;
    let node2_addr = format!("/ip4/{HOST_FOR_TEST}/udp/{node2_port}/quic-v1");

    let node3_port = BASE_PORT_FOR_TEST + 2;
    let node3_addr = format!("/ip4/{HOST_FOR_TEST}/udp/{node3_port}/quic-v1");

    let config1 = Config::new(node1_addr.clone(), node2_addr.clone())
        .with_contact_info_interval(Duration::from_millis(100));
    let config2 = Config::new(node2_addr.clone(), node1_addr.clone())
        .with_contact_info_interval(Duration::from_millis(100));
    let config3 = Config::new(node3_addr.clone(), node2_addr.clone())
        .with_contact_info_interval(Duration::from_millis(100));

    // Create channels for system messages
    let (system_tx1, _) = mpsc::channel::<SystemMessage>(100);
    let (system_tx2, system_rx2) = mpsc::channel::<SystemMessage>(100);
    let (system_tx3, mut system_rx3) = mpsc::channel::<SystemMessage>(100);
    // node2 relays to node3 only once its mempool accepts the message.
    spawn_mempool_verdicts(system_rx2, vec![]);

    // Create gossip instances
    let mut gossip1 = SnapchainGossip::create(
        keypair1.clone(),
        &config1,
        Some(system_tx1),
        true,
        FarcasterNetwork::Devnet,
        statsd_client(),
    )
    .await
    .unwrap();
    let mut gossip2 = SnapchainGossip::create(
        keypair2.clone(),
        &config2,
        Some(system_tx2),
        false,
        FarcasterNetwork::Devnet,
        statsd_client(),
    )
    .await
    .unwrap();

    let mut gossip3 = SnapchainGossip::create(
        keypair3.clone(),
        &config3,
        Some(system_tx3),
        false,
        FarcasterNetwork::Devnet,
        statsd_client(),
    )
    .await
    .unwrap();

    let gossip_tx1 = gossip1.tx.clone();

    // Spawn gossip tasks
    tokio::spawn(async move {
        gossip1.start().await;
    });
    tokio::spawn(async move {
        gossip2.start().await;
    });
    tokio::spawn(async move {
        gossip3.start().await;
    });

    // Wait for connection to establish
    tokio::time::sleep(Duration::from_secs(1)).await;

    // Create a test message
    let mut cast_add = messages_factory::casts::create_cast_add(123, "test", None, None);
    // Set data to None, so we can test that gossip populates data from data_bytes
    cast_add.data_bytes = Some(cast_add.data.unwrap().encode_to_vec());
    cast_add.data = None;

    let mempool_msg = MempoolMessage::UserMessage(cast_add.clone());
    // Send message from node1 to node2
    gossip_tx1
        .send(GossipEvent::BroadcastMempoolMessage(mempool_msg.clone()))
        .await
        .unwrap();

    // Sending the same message twice will cause the second message to be dropped
    gossip_tx1
        .send(GossipEvent::BroadcastMempoolMessage(mempool_msg))
        .await
        .unwrap();

    // Wait for message to be received with timeout. Node 1 is not connected directly to node 3 via bootstrap, but autodiscovery should cause it to find node 3.
    let receive_counts = wait_for_message(&mut system_rx3, cast_add).await;
    assert_eq!(receive_counts, 1);
}

/// The mesh-diagnostics responder serves only validator peers: a request from a
/// configured validator is answered, one from a non-validator is refused.
#[tokio::test]
#[serial]
async fn test_diagnostics_only_serves_validators() {
    let keypair1 = Keypair::generate();
    let keypair2 = Keypair::generate();
    let keypair3 = Keypair::generate();

    let peer_id = |kp: &Keypair| libp2p::identity::PublicKey::from(kp.public()).to_peer_id();
    let pid1 = peer_id(&keypair1); // responder
    let pid2 = peer_id(&keypair2); // validator requester

    let base = BASE_PORT_FOR_TEST + 20;
    let node1_addr = format!("/ip4/{HOST_FOR_TEST}/udp/{base}/quic-v1");
    let node2_addr = format!("/ip4/{HOST_FOR_TEST}/udp/{}/quic-v1", base + 1);
    let node3_addr = format!("/ip4/{HOST_FOR_TEST}/udp/{}/quic-v1", base + 2);

    // node2 and node3 both bootstrap to node1 so both connect to the responder.
    let config1 = Config::new(node1_addr.clone(), node2_addr.clone());
    let config2 = Config::new(node2_addr.clone(), node1_addr.clone());
    let config3 = Config::new(node3_addr.clone(), node1_addr.clone());

    let (system_tx1, _) = mpsc::channel::<SystemMessage>(100);
    let (system_tx2, _) = mpsc::channel::<SystemMessage>(100);
    let (system_tx3, _) = mpsc::channel::<SystemMessage>(100);

    let mut gossip1 = SnapchainGossip::create(
        keypair1.clone(),
        &config1,
        Some(system_tx1),
        false,
        FarcasterNetwork::Devnet,
        statsd_client(),
    )
    .await
    .unwrap();
    let mut gossip2 = SnapchainGossip::create(
        keypair2.clone(),
        &config2,
        Some(system_tx2),
        false,
        FarcasterNetwork::Devnet,
        statsd_client(),
    )
    .await
    .unwrap();
    let mut gossip3 = SnapchainGossip::create(
        keypair3.clone(),
        &config3,
        Some(system_tx3),
        false,
        FarcasterNetwork::Devnet,
        statsd_client(),
    )
    .await
    .unwrap();

    // node1 serves diagnostics only to node2 (a "validator"), not node3.
    gossip1.set_validator_peers(std::collections::HashSet::from([pid2]));

    let gossip_tx2 = gossip2.tx.clone();
    let gossip_tx3 = gossip3.tx.clone();

    tokio::spawn(async move {
        gossip1.start().await;
    });
    tokio::spawn(async move {
        gossip2.start().await;
    });
    tokio::spawn(async move {
        gossip3.start().await;
    });

    // Let connections establish.
    tokio::time::sleep(Duration::from_secs(2)).await;

    // node2 is a validator → request is served.
    let (tx, rx) = tokio::sync::oneshot::channel();
    gossip_tx2
        .send(GossipEvent::SendMeshViewRequest(
            pid1,
            crate::proto::GetMeshViewRequest::default(),
            tx,
        ))
        .await
        .unwrap();
    let allowed = time::timeout(Duration::from_secs(4), rx)
        .await
        .expect("validator request timed out")
        .expect("oneshot dropped");
    assert!(
        allowed.is_ok(),
        "validator peer should be served, got {allowed:?}"
    );

    // node3 is not a validator → request is refused (OutboundFailure → Err).
    let (tx, rx) = tokio::sync::oneshot::channel();
    gossip_tx3
        .send(GossipEvent::SendMeshViewRequest(
            pid1,
            crate::proto::GetMeshViewRequest::default(),
            tx,
        ))
        .await
        .unwrap();
    let refused = time::timeout(Duration::from_secs(8), rx)
        .await
        .expect("non-validator request timed out")
        .expect("oneshot dropped");
    assert!(
        refused.is_err(),
        "non-validator peer should be refused, got {refused:?}"
    );
}

/// Mimic the RPC layer's validator classification so the renderer's
/// validator-only graph/counters exercise these peers.
fn classify_as_validators(mut view: crate::proto::MeshView) -> crate::proto::MeshView {
    if let Some(l) = view.local.as_mut() {
        l.is_validator = true;
    }
    for p in view.peers.iter_mut() {
        p.node_type = crate::proto::MeshNodeType::Validator as i32;
    }
    view
}

#[tokio::test]
#[serial]
async fn mesh_view_tags_direct_peers_as_direct_links() {
    // Two validators configured as each other's libp2p direct/explicit peers (the
    // mainnet/testnet topology). Gossipsub forwards published messages to explicit
    // peers but keeps them OUT of `mesh_peers()`, so the peer must report
    // `direct_peer=true` + consensus `in_mesh=false` and render as a `◆` direct
    // link — never a `○` sub-only or a partition. This is the testnet repro.
    let keypair1 = Keypair::generate();
    let keypair2 = Keypair::generate();
    let peer_id = |kp: &Keypair| libp2p::identity::PublicKey::from(kp.public()).to_peer_id();
    let pid2 = peer_id(&keypair2);

    let base = BASE_PORT_FOR_TEST + 30;
    let node1_addr = format!("/ip4/{HOST_FOR_TEST}/udp/{base}/quic-v1");
    let node2_addr = format!("/ip4/{HOST_FOR_TEST}/udp/{}/quic-v1", base + 1);

    // Each node lists the OTHER's PeerId as a direct peer — exactly what
    // setup_local_testnet now generates by default.
    let config1 = Config::new(node1_addr.clone(), node2_addr.clone())
        .with_direct_peers(peer_id(&keypair2).to_base58());
    let config2 = Config::new(node2_addr.clone(), node1_addr.clone())
        .with_direct_peers(peer_id(&keypair1).to_base58());

    let (system_tx1, _) = mpsc::channel::<SystemMessage>(100);
    let (system_tx2, _) = mpsc::channel::<SystemMessage>(100);

    let mut gossip1 = SnapchainGossip::create(
        keypair1.clone(),
        &config1,
        Some(system_tx1),
        false,
        FarcasterNetwork::Devnet,
        statsd_client(),
    )
    .await
    .unwrap();
    let mut gossip2 = SnapchainGossip::create(
        keypair2.clone(),
        &config2,
        Some(system_tx2),
        false,
        FarcasterNetwork::Devnet,
        statsd_client(),
    )
    .await
    .unwrap();

    let gossip_tx1 = gossip1.tx.clone();
    tokio::spawn(async move {
        gossip1.start().await;
    });
    tokio::spawn(async move {
        gossip2.start().await;
    });

    // Poll until node1 sees node2 as a connected direct peer with at least one
    // visible subscription. (Explicit peers can race their per-topic resub under
    // CPU contention from other tests' leaked gossip loops, so we don't pin to a
    // specific topic here — the consensus-specific `◆`/no-partition rendering is
    // covered deterministically by the render.rs unit tests.)
    let deadline = time::Instant::now() + Duration::from_secs(15);
    let mut found = None;
    while time::Instant::now() < deadline {
        let (tx, rx) = tokio::sync::oneshot::channel();
        gossip_tx1.send(GossipEvent::GetMeshView(tx)).await.unwrap();
        let view: crate::proto::MeshView = time::timeout(Duration::from_secs(2), rx)
            .await
            .expect("mesh view timed out")
            .expect("oneshot dropped");
        if let Some(p) = view.peers.iter().find(|p| p.peer_id == pid2.to_bytes()) {
            if p.direct_peer && p.topics.iter().any(|t| t.subscribed) {
                found = Some((view.clone(), p.clone()));
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(400)).await;
    }
    let (view, peer) = found.expect("node1 never saw node2 as a subscribed direct peer");

    // The gossip-layer invariant behind the testnet bug: an explicit/direct peer
    // is tagged `direct_peer` and is excluded from the gossipsub mesh on EVERY
    // topic it is subscribed to (so it would render `◆`, never `●`).
    assert!(peer.direct_peer, "node2 should be a direct peer");
    assert!(
        peer.topics.iter().any(|t| t.subscribed),
        "node2 should be subscribed to at least one topic"
    );
    assert!(
        peer.topics.iter().all(|t| !t.in_mesh),
        "explicit/direct peers must never appear in the gossipsub mesh: {:?}",
        peer.topics
    );

    // End-to-end render: a subscribed direct peer shows up as a `◆` direct link.
    let view = classify_as_validators(view);
    let topics = crate::network::mesh::render::parse_topics(Some("consensus,mempool,contact-info"));
    let rendered = crate::network::mesh::render::render_mesh_view(&view, &topics);
    assert!(
        rendered.contains("◆"),
        "expected a direct-link glyph for the direct peer:\n{rendered}"
    );
}

#[tokio::test]
#[serial]
async fn mesh_view_tags_meshed_peers_as_in_mesh() {
    // Without direct_peers the two validators form an emergent gossipsub mesh: the
    // peer reports consensus `in_mesh=true` (and `direct_peer=false`) and renders
    // `●`. Guards the original (non-explicit-peer) mesh-rendering path.
    let keypair1 = Keypair::generate();
    let keypair2 = Keypair::generate();
    let peer_id = |kp: &Keypair| libp2p::identity::PublicKey::from(kp.public()).to_peer_id();
    let pid2 = peer_id(&keypair2);

    let base = BASE_PORT_FOR_TEST + 32;
    let node1_addr = format!("/ip4/{HOST_FOR_TEST}/udp/{base}/quic-v1");
    let node2_addr = format!("/ip4/{HOST_FOR_TEST}/udp/{}/quic-v1", base + 1);

    let config1 = Config::new(node1_addr.clone(), node2_addr.clone());
    let config2 = Config::new(node2_addr.clone(), node1_addr.clone());

    let (system_tx1, _) = mpsc::channel::<SystemMessage>(100);
    let (system_tx2, _) = mpsc::channel::<SystemMessage>(100);

    let mut gossip1 = SnapchainGossip::create(
        keypair1.clone(),
        &config1,
        Some(system_tx1),
        false,
        FarcasterNetwork::Devnet,
        statsd_client(),
    )
    .await
    .unwrap();
    let mut gossip2 = SnapchainGossip::create(
        keypair2.clone(),
        &config2,
        Some(system_tx2),
        false,
        FarcasterNetwork::Devnet,
        statsd_client(),
    )
    .await
    .unwrap();

    let gossip_tx1 = gossip1.tx.clone();
    tokio::spawn(async move {
        gossip1.start().await;
    });
    tokio::spawn(async move {
        gossip2.start().await;
    });

    // Poll until node2 grafts into node1's consensus mesh (a few heartbeats).
    let deadline = time::Instant::now() + Duration::from_secs(20);
    let mut found = None;
    while time::Instant::now() < deadline {
        let (tx, rx) = tokio::sync::oneshot::channel();
        gossip_tx1.send(GossipEvent::GetMeshView(tx)).await.unwrap();
        let view: crate::proto::MeshView = time::timeout(Duration::from_secs(2), rx)
            .await
            .expect("mesh view timed out")
            .expect("oneshot dropped");
        if let Some(p) = view.peers.iter().find(|p| p.peer_id == pid2.to_bytes()) {
            if p.topics.iter().any(|t| t.topic == "consensus" && t.in_mesh) {
                found = Some((view.clone(), p.clone()));
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    let (view, peer) = found.expect("node2 never joined node1's consensus mesh");

    assert!(
        !peer.direct_peer,
        "node2 is not configured as a direct peer"
    );
    let consensus = peer
        .topics
        .iter()
        .find(|t| t.topic == "consensus")
        .expect("consensus membership");
    assert!(consensus.in_mesh, "a meshed peer should report in_mesh");

    let view = classify_as_validators(view);
    let topics = crate::network::mesh::render::parse_topics(None);
    let rendered = crate::network::mesh::render::render_mesh_view(&view, &topics);
    assert!(
        rendered.contains("●"),
        "expected an in-mesh glyph:\n{rendered}"
    );
}

#[tokio::test]
#[serial]
async fn test_bootstrap_peer_reconnection() {
    // Create two keypairs for our test nodes
    let keypair1 = Keypair::generate();
    let keypair2 = Keypair::generate();

    // Create configs with different ports
    let node1_port = BASE_PORT_FOR_TEST + 10; // Use different ports from other tests
    let node1_addr = format!("/ip4/{HOST_FOR_TEST}/udp/{node1_port}/quic-v1");

    let node2_port = BASE_PORT_FOR_TEST + 11;
    let node2_addr = format!("/ip4/{HOST_FOR_TEST}/udp/{node2_port}/quic-v1");

    // Node1 will try to connect to Node2
    let config1 = Config::new(node1_addr.clone(), node2_addr.clone())
        .with_bootstrap_reconnect_interval(Duration::from_secs(1))
        .with_announce_address(node1_addr.clone());

    let config2 = Config::new(node2_addr.clone(), node1_addr.clone())
        .with_announce_address(node2_addr.clone());

    // Create channels for system messages
    let (system_tx1, _) = mpsc::channel::<SystemMessage>(100);
    let (system_tx2, _) = mpsc::channel::<SystemMessage>(100);

    // Start node2 first
    let mut gossip2 = SnapchainGossip::create(
        keypair2.clone(),
        &config2,
        Some(system_tx2),
        false,
        FarcasterNetwork::Devnet,
        statsd_client(),
    )
    .await
    .unwrap();

    let node2_handle = tokio::spawn(async move {
        gossip2.start().await;
    });

    // Create node1 instance
    let mut gossip1 = SnapchainGossip::create(
        keypair1.clone(),
        &config1,
        Some(system_tx1),
        false,
        FarcasterNetwork::Devnet,
        statsd_client(),
    )
    .await
    .unwrap();

    let gossip_tx1 = gossip1.tx.clone();

    // Start node1
    tokio::spawn(async move {
        gossip1.start().await;
    });

    // Wait for initial connection
    tokio::time::sleep(Duration::from_secs(1)).await;

    // Now stop node2 (this will cause the connection to be lost)
    node2_handle.abort();
    tokio::time::sleep(Duration::from_secs(1)).await;

    // Create a new node2 and start it again (to test reconnection)
    let (system_tx2, mut system_rx2) = mpsc::channel::<SystemMessage>(100);
    let mut gossip2 = SnapchainGossip::create(
        keypair2.clone(),
        &Config::new(node2_addr.clone(), node1_addr.clone()),
        Some(system_tx2),
        false,
        FarcasterNetwork::Devnet,
        statsd_client(),
    )
    .await
    .unwrap();

    tokio::spawn(async move {
        gossip2.start().await;
    });

    // Wait for reconnection attempts (timer is 30 seconds, but we only wait a bit)
    tokio::time::sleep(Duration::from_secs(2)).await;

    let cast_add = messages_factory::casts::create_cast_add(123, "test", None, None);
    let mempool_msg = MempoolMessage::UserMessage(cast_add.clone());
    // Send message from node1 to node2
    gossip_tx1
        .send(GossipEvent::BroadcastMempoolMessage(mempool_msg.clone()))
        .await
        .unwrap();

    let receive_counts = wait_for_message(&mut system_rx2, cast_add).await;
    assert_eq!(receive_counts, 1);
}

/// Regression test for #865: read nodes must subscribe to MEMPOOL_TOPIC so that
/// they receive mempool gossip from validator peers. Before the fix, a read
/// node never joined the mempool mesh and never delivered inbound mempool
/// messages to its system channel, regardless of how many validator peers
/// were publishing.
#[tokio::test]
#[serial]
async fn test_read_node_receives_mempool_gossip() {
    let validator_keypair = Keypair::generate();
    let read_node_keypair = Keypair::generate();

    let validator_port = BASE_PORT_FOR_TEST + 20;
    let validator_addr = format!("/ip4/{HOST_FOR_TEST}/udp/{validator_port}/quic-v1");

    let read_node_port = BASE_PORT_FOR_TEST + 21;
    let read_node_addr = format!("/ip4/{HOST_FOR_TEST}/udp/{read_node_port}/quic-v1");

    let validator_config = Config::new(validator_addr.clone(), read_node_addr.clone())
        .with_contact_info_interval(Duration::from_millis(100));
    let read_node_config = Config::new(read_node_addr.clone(), validator_addr.clone())
        .with_contact_info_interval(Duration::from_millis(100));

    let (validator_system_tx, _) = mpsc::channel::<SystemMessage>(100);
    let (read_node_system_tx, mut read_node_system_rx) = mpsc::channel::<SystemMessage>(100);

    let mut validator_gossip = SnapchainGossip::create(
        validator_keypair,
        &validator_config,
        Some(validator_system_tx),
        false,
        FarcasterNetwork::Devnet,
        statsd_client(),
    )
    .await
    .unwrap();

    let mut read_node_gossip = SnapchainGossip::create(
        read_node_keypair,
        &read_node_config,
        Some(read_node_system_tx),
        true,
        FarcasterNetwork::Devnet,
        statsd_client(),
    )
    .await
    .unwrap();

    let validator_tx = validator_gossip.tx.clone();

    tokio::spawn(async move { validator_gossip.start().await });
    tokio::spawn(async move { read_node_gossip.start().await });

    let cast_add = messages_factory::casts::create_cast_add(456, "regression", None, None);
    let received = publish_until_received(
        validator_tx,
        &mut read_node_system_rx,
        cast_add,
        Duration::from_secs(10),
    )
    .await;
    assert!(
        received,
        "read node did not receive mempool gossip from validator within deadline"
    );
}

/// Multi-hop variant of the regression test. Topology:
///
/// ```text
///   read_node_1  <-->  read_node_2  <-->  validator
/// ```
///
/// `read_node_1` and `validator` only bootstrap to `read_node_2`, never to
/// each other, and autodiscovery is left off (default). For a mempool message
/// published on `read_node_1` to reach `validator`, gossipsub must forward
/// it through `read_node_2`'s mempool-topic mesh. Crucially, this is
/// distinguishable from the fanout-fallback path that makes the simpler 2-node
/// regression pass even when read nodes don't subscribe: in the bug scenario
/// `read_node_2` isn't subscribed to MEMPOOL_TOPIC, `read_node_1`'s only
/// direct peer that knows the topic is no one, fanout has nothing to fall back
/// to, and the publish never leaves `read_node_1`.
#[tokio::test]
#[serial]
async fn test_read_node_relays_mempool_gossip() {
    let read_node_1_keypair = Keypair::generate();
    let read_node_2_keypair = Keypair::generate();
    let validator_keypair = Keypair::generate();

    let read_node_1_port = BASE_PORT_FOR_TEST + 30;
    let read_node_1_addr = format!("/ip4/{HOST_FOR_TEST}/udp/{read_node_1_port}/quic-v1");

    let read_node_2_port = BASE_PORT_FOR_TEST + 31;
    let read_node_2_addr = format!("/ip4/{HOST_FOR_TEST}/udp/{read_node_2_port}/quic-v1");

    let validator_port = BASE_PORT_FOR_TEST + 32;
    let validator_addr = format!("/ip4/{HOST_FOR_TEST}/udp/{validator_port}/quic-v1");

    // read_node_1 and validator only bootstrap to read_node_2, never to each
    // other. read_node_2 has no bootstrap (it'll be dialled by the others).
    let read_node_1_config = Config::new(read_node_1_addr.clone(), read_node_2_addr.clone())
        .with_contact_info_interval(Duration::from_millis(100));
    let read_node_2_config = Config::new(read_node_2_addr.clone(), "".to_string())
        .with_contact_info_interval(Duration::from_millis(100));
    let validator_config = Config::new(validator_addr.clone(), read_node_2_addr.clone())
        .with_contact_info_interval(Duration::from_millis(100));

    let (read_node_1_system_tx, _) = mpsc::channel::<SystemMessage>(100);
    let (read_node_2_system_tx, read_node_2_system_rx) = mpsc::channel::<SystemMessage>(100);
    spawn_mempool_verdicts(read_node_2_system_rx, vec![]);
    let (validator_system_tx, mut validator_system_rx) = mpsc::channel::<SystemMessage>(100);

    let mut read_node_1_gossip = SnapchainGossip::create(
        read_node_1_keypair,
        &read_node_1_config,
        Some(read_node_1_system_tx),
        true,
        FarcasterNetwork::Devnet,
        statsd_client(),
    )
    .await
    .unwrap();

    let mut read_node_2_gossip = SnapchainGossip::create(
        read_node_2_keypair,
        &read_node_2_config,
        Some(read_node_2_system_tx),
        true,
        FarcasterNetwork::Devnet,
        statsd_client(),
    )
    .await
    .unwrap();

    let mut validator_gossip = SnapchainGossip::create(
        validator_keypair,
        &validator_config,
        Some(validator_system_tx),
        false,
        FarcasterNetwork::Devnet,
        statsd_client(),
    )
    .await
    .unwrap();

    let read_node_1_tx = read_node_1_gossip.tx.clone();

    tokio::spawn(async move { read_node_1_gossip.start().await });
    tokio::spawn(async move { read_node_2_gossip.start().await });
    tokio::spawn(async move { validator_gossip.start().await });

    let cast_add = messages_factory::casts::create_cast_add(789, "multi-hop", None, None);
    let received = publish_until_received(
        read_node_1_tx,
        &mut validator_system_rx,
        cast_add,
        Duration::from_secs(15),
    )
    .await;
    assert!(
        received,
        "validator did not receive mempool gossip relayed through read_node_2 within deadline"
    );
}

/// A node relays a mempool message only after its own mempool accepts it. `a` and `c` only
/// bootstrap to `b`, so anything `c` receives was relayed by `b`.
#[tokio::test]
#[serial]
async fn test_mempool_gossip_is_relayed_only_once_accepted() {
    let addr = |offset: u32| {
        let port = BASE_PORT_FOR_TEST + offset;
        format!("/ip4/{HOST_FOR_TEST}/udp/{port}/quic-v1")
    };
    let (a_addr, b_addr, c_addr) = (addr(50), addr(51), addr(52));
    let config = |address: &String, bootstrap: &String| {
        Config::new(address.clone(), bootstrap.clone())
            .with_contact_info_interval(Duration::from_millis(100))
    };

    let (a_system_tx, a_system_rx) = mpsc::channel::<SystemMessage>(100);
    let (b_system_tx, b_system_rx) = mpsc::channel::<SystemMessage>(100);
    let (c_system_tx, mut c_system_rx) = mpsc::channel::<SystemMessage>(100);
    let mut nodes = vec![];
    for (address, bootstrap, system_tx) in [
        (&a_addr, &b_addr, a_system_tx),
        (&b_addr, &"".to_string(), b_system_tx),
        (&c_addr, &b_addr, c_system_tx),
    ] {
        nodes.push(
            SnapchainGossip::create(
                Keypair::generate(),
                &config(address, bootstrap),
                Some(system_tx),
                false,
                FarcasterNetwork::Devnet,
                statsd_client(),
            )
            .await
            .unwrap(),
        );
    }
    let a_tx = nodes[0].tx.clone();
    for mut node in nodes {
        tokio::spawn(async move { node.start().await });
    }

    let genuine = messages_factory::casts::create_cast_add(789, "genuine", None, None);
    let forged = messages_factory::casts::create_cast_add(789, "forged", None, None);
    spawn_mempool_verdicts(a_system_rx, vec![]);
    spawn_mempool_verdicts(b_system_rx, vec![forged.hash.clone()]);

    assert!(
        publish_until_received(
            a_tx.clone(),
            &mut c_system_rx,
            genuine,
            Duration::from_secs(15)
        )
        .await,
        "c did not receive a message b accepted"
    );
    assert!(
        !publish_until_received(a_tx, &mut c_system_rx, forged, Duration::from_secs(5)).await,
        "c received a message b rejected"
    );
}

/// A node that can't hand a mempool message to its mempool doesn't relay it. `a` and `c` only
/// bootstrap to `b`, so anything `c` receives was relayed by `b`.
#[tokio::test]
#[serial]
async fn test_mempool_gossip_is_not_relayed_when_the_node_cannot_take_it() {
    let addr = |offset: u32| {
        let port = BASE_PORT_FOR_TEST + offset;
        format!("/ip4/{HOST_FOR_TEST}/udp/{port}/quic-v1")
    };
    let (a_addr, b_addr, c_addr) = (addr(60), addr(61), addr(62));
    let config = |address: &String, bootstrap: &String| {
        Config::new(address.clone(), bootstrap.clone())
            .with_contact_info_interval(Duration::from_millis(100))
    };

    let (a_system_tx, a_system_rx) = mpsc::channel::<SystemMessage>(100);
    let (b_system_tx, b_system_rx) = mpsc::channel::<SystemMessage>(100);
    let (c_system_tx, mut c_system_rx) = mpsc::channel::<SystemMessage>(100);
    let mut nodes = vec![];
    for (address, bootstrap, system_tx) in [
        (&a_addr, &b_addr, a_system_tx),
        (&b_addr, &"".to_string(), b_system_tx),
        (&c_addr, &b_addr, c_system_tx),
    ] {
        nodes.push(
            SnapchainGossip::create(
                Keypair::generate(),
                &config(address, bootstrap),
                Some(system_tx),
                false,
                FarcasterNetwork::Devnet,
                statsd_client(),
            )
            .await
            .unwrap(),
        );
    }
    let a_tx = nodes[0].tx.clone();
    for mut node in nodes {
        tokio::spawn(async move { node.start().await });
    }
    spawn_mempool_verdicts(a_system_rx, vec![]);
    let (stop_b, stop_b_rx) = tokio::sync::oneshot::channel();
    spawn_mempool_verdicts_until(b_system_rx, stop_b_rx);

    let before = messages_factory::casts::create_cast_add(789, "before", None, None);
    assert!(
        publish_until_received(
            a_tx.clone(),
            &mut c_system_rx,
            before,
            Duration::from_secs(15)
        )
        .await,
        "c did not receive a message b accepted"
    );

    stop_b.send(()).unwrap();
    let after = messages_factory::casts::create_cast_add(789, "after", None, None);
    assert!(
        !publish_until_received(a_tx, &mut c_system_rx, after, Duration::from_secs(5)).await,
        "c received a message b could not hand to its mempool"
    );
}

fn full_proposal_from(proposer: &Keypair) -> FullProposal {
    let header = ShardHeader {
        height: Some(Height::new(1, 1)),
        timestamp: 0,
        parent_hash: vec![],
        shard_root: vec![],
        transactions_root: vec![],
    };
    FullProposal {
        height: header.height,
        round: 0,
        proposer: proposer.public().to_bytes().to_vec(),
        proposed_value: Some(full_proposal::ProposedValue::Shard(ShardChunk {
            hash: shard_chunk_hash(&header),
            header: Some(header),
            transactions: vec![],
            commits: None,
        })),
    }
}

/// A full proposal reaches consensus only when its gossip author is the proposer it names,
/// and it is attributed to that author.
#[tokio::test]
#[serial]
async fn test_full_proposal_must_be_published_by_its_proposer() {
    let publisher_keypair = Keypair::generate();
    let receiver_keypair = Keypair::generate();
    let other_validator = Keypair::generate();

    let publisher_addr = format!(
        "/ip4/{HOST_FOR_TEST}/udp/{}/quic-v1",
        BASE_PORT_FOR_TEST + 42
    );
    let receiver_addr = format!(
        "/ip4/{HOST_FOR_TEST}/udp/{}/quic-v1",
        BASE_PORT_FOR_TEST + 43
    );

    let (publisher_system_tx, _) = mpsc::channel::<SystemMessage>(100);
    let (receiver_system_tx, mut receiver_system_rx) = mpsc::channel::<SystemMessage>(100);
    let mut publisher = SnapchainGossip::create(
        publisher_keypair.clone(),
        &Config::new(publisher_addr.clone(), receiver_addr.clone()),
        Some(publisher_system_tx),
        false,
        FarcasterNetwork::Devnet,
        statsd_client(),
    )
    .await
    .unwrap();
    let mut receiver = SnapchainGossip::create(
        receiver_keypair,
        &Config::new(receiver_addr, publisher_addr),
        Some(receiver_system_tx),
        false,
        FarcasterNetwork::Devnet,
        statsd_client(),
    )
    .await
    .unwrap();
    let publisher_tx = publisher.tx.clone();
    tokio::spawn(async move { publisher.start().await });
    tokio::spawn(async move { receiver.start().await });

    let own = full_proposal_from(&publisher_keypair);
    let impersonated = full_proposal_from(&other_validator);
    let publisher_task = tokio::spawn(async move {
        loop {
            for proposal in [&impersonated, &own] {
                if publisher_tx
                    .send(GossipEvent::BroadcastFullProposal(proposal.clone()))
                    .await
                    .is_err()
                {
                    return;
                }
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    });

    let publisher_peer_id = MalachitePeerId::from_libp2p(
        &libp2p::identity::PublicKey::from(publisher_keypair.public()).to_peer_id(),
    );
    let mut received_own = false;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while tokio::time::Instant::now() < deadline {
        let Ok(Some(SystemMessage::MalachiteNetwork(
            _,
            MalachiteNetworkEvent::Message(Channel::ProposalParts, from, bytes),
        ))) = tokio::time::timeout(Duration::from_millis(200), receiver_system_rx.recv()).await
        else {
            continue;
        };
        let proposal = FullProposal::decode(bytes).unwrap();
        assert_eq!(
            proposal.proposer,
            publisher_keypair.public().to_bytes().to_vec(),
            "delivered a full proposal not published by its proposer"
        );
        assert_eq!(from, publisher_peer_id);
        received_own = true;
    }
    publisher_task.abort();
    assert!(
        received_own,
        "proposer's own full proposal was not delivered"
    );
}

#[tokio::test]
#[serial]
async fn test_malformed_gossip_messages_are_dropped() {
    use crate::proto::{
        full_proposal::ProposedValue, gossip_message, ContactInfo, ContactInfoBody, FullProposal,
        GossipMessage, Height,
    };
    use crate::utils::factory::shard_chunk_factory;
    use libp2p::PeerId;

    let addr = format!(
        "/ip4/{HOST_FOR_TEST}/udp/{}/quic-v1",
        BASE_PORT_FOR_TEST + 40
    );
    let config = Config::new(addr.clone(), addr);
    let (system_tx, _system_rx) = mpsc::channel::<SystemMessage>(100);
    let mut gossip = SnapchainGossip::create(
        Keypair::generate(),
        &config,
        Some(system_tx),
        false,
        FarcasterNetwork::Devnet,
        statsd_client(),
    )
    .await
    .unwrap();
    let peer = PeerId::random();
    let proposer = Keypair::generate();
    let author = Some(libp2p::identity::PublicKey::from(proposer.public()).to_peer_id());

    let encode = |message| {
        GossipMessage {
            gossip_message: Some(message),
        }
        .encode_to_vec()
    };
    let well_formed = FullProposal {
        height: Some(Height::new(1, 1)),
        round: 0,
        proposer: proposer.public().to_bytes().to_vec(),
        proposed_value: Some(ProposedValue::Shard(
            shard_chunk_factory::create_shard_chunk(1, Some(1), Some(0)),
        )),
    };

    let forwarded = gossip.map_gossip_bytes_to_system_message(
        peer,
        author,
        encode(gossip_message::GossipMessage::FullProposal(
            well_formed.clone(),
        )),
    );
    assert!(matches!(
        forwarded,
        Some(SystemMessage::MalachiteNetwork(_, _))
    ));

    let malformed = [
        FullProposal {
            height: None,
            ..well_formed.clone()
        },
        FullProposal {
            proposed_value: None,
            ..well_formed.clone()
        },
        FullProposal {
            round: -1,
            ..well_formed.clone()
        },
        FullProposal {
            round: u32::MAX as i64 + 1,
            ..well_formed.clone()
        },
    ];
    for proposal in malformed {
        let forwarded = gossip.map_gossip_bytes_to_system_message(
            peer,
            author,
            encode(gossip_message::GossipMessage::FullProposal(
                proposal.clone(),
            )),
        );
        assert!(forwarded.is_none(), "forwarded {proposal:?}");
    }

    let contact_info = gossip.map_gossip_bytes_to_system_message(
        peer,
        author,
        encode(gossip_message::GossipMessage::ContactInfoMessage(
            ContactInfo {
                body: Some(ContactInfoBody {
                    peer_id: vec![1, 2, 3],
                    ..Default::default()
                }),
            },
        )),
    );
    assert!(contact_info.is_none());
}

fn mempool_add(message: Message) -> SystemMessage {
    SystemMessage::Mempool(MempoolRequest::AddMessage(
        MempoolMessage::UserMessage(message),
        MempoolSource::Gossip,
        None,
    ))
}

fn non_mempool_message() -> SystemMessage {
    SystemMessage::MalachiteNetwork(
        crate::consensus::consensus::MalachiteEventShard::None,
        MalachiteNetworkEvent::Listening(
            format!("/ip4/{HOST_FOR_TEST}/udp/1/quic-v1")
                .parse()
                .unwrap(),
        ),
    )
}

#[test]
fn test_gossip_routes_by_topic_and_content() {
    use GossipTopicKind::{Consensus, ContactInfo, DecidedValues, Mempool};
    let cast = messages_factory::casts::create_cast_add(789, "routed", None, None);

    assert!(matches!(
        route_gossip_message(Mempool, Some(mempool_add(cast.clone()))),
        GossipRoute::AwaitMempool(MempoolMessage::UserMessage(m), MempoolSource::Gossip) if m.hash == cast.hash
    ));
    assert!(matches!(
        route_gossip_message(Consensus, Some(non_mempool_message())),
        GossipRoute::Deliver(SystemMessage::MalachiteNetwork(..))
    ));
    // Mempool content off the mempool topic, or other content on it, is never delivered.
    assert!(matches!(
        route_gossip_message(Consensus, Some(mempool_add(cast))),
        GossipRoute::Verdict(MessageAcceptance::Reject)
    ));
    assert!(matches!(
        route_gossip_message(Mempool, Some(non_mempool_message())),
        GossipRoute::Verdict(MessageAcceptance::Reject)
    ));
    // Nothing to deliver: dropped on the mempool topic, relayed for handled contact info,
    // and rejected on the other topics, where it means the message failed a check.
    assert!(matches!(
        route_gossip_message(Mempool, None),
        GossipRoute::Verdict(MessageAcceptance::Ignore)
    ));
    assert!(matches!(
        route_gossip_message(ContactInfo, None),
        GossipRoute::Verdict(MessageAcceptance::Accept)
    ));
    for topic in [Consensus, DecidedValues] {
        assert!(matches!(
            route_gossip_message(topic, None),
            GossipRoute::Verdict(MessageAcceptance::Reject)
        ));
    }
}

fn gossip_message_on(
    topic: &str,
    author: Option<libp2p::PeerId>,
    len: usize,
) -> libp2p::gossipsub::Message {
    libp2p::gossipsub::Message {
        source: author,
        data: vec![0; len],
        sequence_number: Some(1),
        topic: libp2p::gossipsub::IdentTopic::new(topic).hash(),
    }
}

#[test]
fn test_gossip_is_screened_by_topic_before_decoding() {
    use crate::network::gossip::MAX_GOSSIP_MESSAGE_SIZE as TRANSPORT_MAX;
    use MessageAcceptance::{Ignore, Reject};
    let validator = libp2p::PeerId::random();
    let outsider = libp2p::PeerId::random();
    let validators = std::collections::HashSet::from([validator]);
    let screen = |topic: &str, author, len, publishers| {
        screen_gossip_message(&gossip_message_on(topic, author, len), publishers)
    };

    // Size caps, checked whoever the author is.
    assert!(screen(
        MEMPOOL_TOPIC,
        Some(outsider),
        MAX_MEMPOOL_GOSSIP_BYTES,
        None
    )
    .is_ok());
    assert!(matches!(
        screen(
            MEMPOOL_TOPIC,
            Some(outsider),
            MAX_MEMPOOL_GOSSIP_BYTES + 1,
            None
        ),
        Err((Reject, "too_large"))
    ));
    assert!(screen(CONTACT_INFO, Some(outsider), MAX_SMALL_GOSSIP_BYTES, None).is_ok());
    assert!(matches!(
        screen(
            CONTACT_INFO,
            Some(outsider),
            MAX_SMALL_GOSSIP_BYTES + 1,
            None
        ),
        Err((Reject, "too_large"))
    ));
    assert!(matches!(
        screen(
            "read-node-peers",
            Some(outsider),
            MAX_SMALL_GOSSIP_BYTES + 1,
            None
        ),
        Err((Reject, "too_large"))
    ));
    assert!(screen(
        CONSENSUS_TOPIC,
        Some(validator),
        TRANSPORT_MAX,
        Some(&validators)
    )
    .is_ok());

    // Validator-only topics, once publishers are configured.
    for topic in [CONSENSUS_TOPIC, "decided-values"] {
        assert!(screen(topic, Some(validator), 100, Some(&validators)).is_ok());
        assert!(matches!(
            screen(topic, Some(outsider), 100, Some(&validators)),
            Err((Ignore, "not_validator"))
        ));
        assert!(matches!(
            screen(topic, None, 100, Some(&validators)),
            Err((Ignore, "not_validator"))
        ));
        assert!(screen(topic, Some(outsider), 100, None).is_ok());
    }
    // Open topics accept any author.
    for topic in [MEMPOOL_TOPIC, CONTACT_INFO, "read-node-peers"] {
        assert!(screen(topic, Some(outsider), 100, Some(&validators)).is_ok());
    }
    assert!(matches!(
        screen("not-a-topic", Some(validator), 100, None),
        Err((Reject, "unknown_topic"))
    ));
}

#[test]
fn test_each_topic_carries_only_its_own_content() {
    use crate::proto::{gossip_message::GossipMessage as Content, *};
    use GossipTopicKind::*;
    let message = |content| GossipMessage {
        gossip_message: Some(content),
    };
    let contents = [
        (
            "consensus",
            message(Content::Consensus(ConsensusMessage::default())),
        ),
        (
            "full_proposal",
            message(Content::FullProposal(FullProposal::default())),
        ),
        (
            "mempool",
            message(Content::MempoolMessage(Default::default())),
        ),
        ("status", message(Content::Status(StatusMessage::default()))),
        (
            "read_node",
            message(Content::ReadNodeMessage(ReadNodeMessage::default())),
        ),
        (
            "contact_info",
            message(Content::ContactInfoMessage(
                crate::proto::ContactInfo::default(),
            )),
        ),
    ];
    let allowed = |topic| match topic {
        Consensus => vec!["consensus", "full_proposal", "status"],
        Mempool => vec!["mempool"],
        DecidedValues => vec!["read_node"],
        ReadNodePeerStatuses => vec!["status"],
        ContactInfo => vec!["contact_info"],
    };
    for topic in [
        Consensus,
        Mempool,
        DecidedValues,
        ReadNodePeerStatuses,
        ContactInfo,
    ] {
        for (name, content) in &contents {
            assert_eq!(
                topic.carries(content),
                allowed(topic).contains(name),
                "{topic:?} carrying {name}"
            );
        }
        assert!(
            !topic.carries(&GossipMessage::default()),
            "{topic:?} carrying nothing"
        );
    }
}

#[test]
fn test_mempool_verdict_from_mempool_answer() {
    assert!(matches!(
        mempool_verdict(Some(Ok(()))),
        MessageAcceptance::Accept
    ));
    assert!(matches!(
        mempool_verdict(Some(Err(HubError::validation_failure("forged")))),
        MessageAcceptance::Reject
    ));
    assert!(matches!(
        mempool_verdict(Some(Err(HubError::duplicate("merged")))),
        MessageAcceptance::Ignore
    ));
    assert!(matches!(
        mempool_verdict(Some(Err(HubError::rate_limited("over quota")))),
        MessageAcceptance::Ignore
    ));
    assert!(matches!(mempool_verdict(None), MessageAcceptance::Ignore));
}

#[tokio::test]
async fn test_gossiped_mempool_message_is_not_queued_behind_a_full_node_channel() {
    let (system_tx, mut system_rx) = mpsc::channel::<SystemMessage>(1);
    let message = |text: &str| {
        MempoolMessage::UserMessage(messages_factory::casts::create_cast_add(
            789, text, None, None,
        ))
    };

    let answer_rx =
        submit_gossiped_mempool_message(&system_tx, message("first"), MempoolSource::Gossip)
            .unwrap();
    assert!(
        submit_gossiped_mempool_message(&system_tx, message("second"), MempoolSource::Gossip)
            .is_err()
    );

    // The queued message carries the channel its answer goes back on.
    match system_rx.recv().await {
        Some(SystemMessage::Mempool(MempoolRequest::AddMessage(_, _, Some(answer_tx)))) => {
            answer_tx.send(Ok(())).unwrap()
        }
        _ => panic!("expected a mempool request with an answer channel"),
    }
    assert_eq!(answer_rx.await.unwrap(), Ok(()));
}

/// Identical bytes on different topics must get different ids. Otherwise a copy sent on the
/// wrong topic, which is rejected, would put the id in gossipsub's duplicate cache and the
/// genuine copy on the right topic would be dropped unseen.
#[test]
fn test_message_ids_are_unique_per_topic() {
    let message_on = |topic: &str| libp2p::gossipsub::Message {
        source: None,
        data: vec![1, 2, 3],
        sequence_number: None,
        topic: libp2p::gossipsub::IdentTopic::new(topic).hash(),
    };

    assert_eq!(
        gossip_message_id(&message_on(MEMPOOL_TOPIC)),
        gossip_message_id(&message_on(MEMPOOL_TOPIC))
    );
    assert_ne!(
        gossip_message_id(&message_on(MEMPOOL_TOPIC)),
        gossip_message_id(&message_on(CONTACT_INFO))
    );
}

/// A consensus proposal or vote reaches consensus only when its gossip author is the validator
/// it names, and it is attributed to that author.
#[tokio::test]
#[serial]
async fn test_consensus_message_must_be_published_by_its_signer() {
    use crate::proto::{
        consensus_message, gossip_message, ConsensusMessage, GossipMessage, Height, Proposal,
        ShardHash, Vote,
    };
    use libp2p::PeerId;

    let addr = format!(
        "/ip4/{HOST_FOR_TEST}/udp/{}/quic-v1",
        BASE_PORT_FOR_TEST + 44
    );
    let (system_tx, _system_rx) = mpsc::channel::<SystemMessage>(100);
    let mut gossip = SnapchainGossip::create(
        Keypair::generate(),
        &Config::new(addr.clone(), addr),
        Some(system_tx),
        false,
        FarcasterNetwork::Devnet,
        statsd_client(),
    )
    .await
    .unwrap();

    let validator = Keypair::generate();
    let validator_key = validator.public().to_bytes().to_vec();
    let validator_peer_id = libp2p::identity::PublicKey::from(validator.public()).to_peer_id();
    let relay = PeerId::random();

    let encode = |message: consensus_message::ConsensusMessage| {
        GossipMessage {
            gossip_message: Some(gossip_message::GossipMessage::Consensus(ConsensusMessage {
                consensus_message: Some(message),
                signature: vec![0u8; 64],
            })),
        }
        .encode_to_vec()
    };
    let proposal = |proposer: Vec<u8>| {
        consensus_message::ConsensusMessage::Proposal(Proposal {
            height: Some(Height::new(1, 1)),
            round: 0,
            pol_round: -1,
            proposer,
            value: Some(ShardHash {
                shard_index: 1,
                hash: vec![9u8; 20],
            }),
        })
    };
    let vote = consensus_message::ConsensusMessage::Vote(Vote {
        height: Some(Height::new(1, 1)),
        round: 0,
        voter: validator_key.clone(),
        ..Default::default()
    });

    for message in [proposal(validator_key.clone()), vote] {
        for author in [None, Some(relay), Some(PeerId::random())] {
            let forwarded =
                gossip.map_gossip_bytes_to_system_message(relay, author, encode(message.clone()));
            assert!(
                forwarded.is_none(),
                "forwarded {message:?} published by {author:?}"
            );
        }

        let forwarded = gossip.map_gossip_bytes_to_system_message(
            relay,
            Some(validator_peer_id),
            encode(message.clone()),
        );
        let Some(SystemMessage::MalachiteNetwork(
            _,
            MalachiteNetworkEvent::Message(Channel::Consensus, from, _),
        )) = forwarded
        else {
            panic!("dropped {message:?} published by its signer");
        };
        assert_eq!(from, MalachitePeerId::from_libp2p(&validator_peer_id));
    }

    let forwarded = gossip.map_gossip_bytes_to_system_message(
        relay,
        Some(validator_peer_id),
        encode(proposal(vec![1, 2, 3])),
    );
    assert!(
        forwarded.is_none(),
        "forwarded a proposal with a malformed proposer key"
    );
}

#[test]
fn bootstrap_redial_skips_only_connected_peers() {
    use super::gossip::bootstrap_addrs_to_redial;
    use libp2p::PeerId;
    use std::collections::{HashMap, HashSet};

    let never_reached = "/ip4/10.0.0.1/udp/3382/quic-v1".to_string();
    let connected = "/ip4/10.0.0.2/udp/3382/quic-v1".to_string();
    let dropped = "/ip4/10.0.0.3/udp/3382/quic-v1".to_string();
    let connected_peer = PeerId::random();
    let dropped_peer = PeerId::random();

    let bootstrap_addrs: HashSet<String> =
        [never_reached.clone(), connected.clone(), dropped.clone()].into();
    let bootstrap_peers: HashMap<String, PeerId> = [
        (connected.clone(), connected_peer),
        (dropped.clone(), dropped_peer),
    ]
    .into();

    let redial = bootstrap_addrs_to_redial(&bootstrap_addrs, &bootstrap_peers, |peer| {
        *peer == connected_peer
    });

    assert_eq!(redial, vec![never_reached, dropped]);
}

#[test]
fn only_read_node_status_without_subscribers_is_an_expected_publish_failure() {
    use super::gossip::publish_failure_is_expected;
    use libp2p::gossipsub::PublishError;

    assert!(publish_failure_is_expected(
        "read-node-peers",
        &PublishError::NoPeersSubscribedToTopic
    ));
    assert!(
        !publish_failure_is_expected("consensus", &PublishError::NoPeersSubscribedToTopic),
        "a validator with no consensus subscribers must still warn"
    );
    assert!(!publish_failure_is_expected(
        "read-node-peers",
        &PublishError::AllQueuesFull(1)
    ));
}

/// Three nodes in a line, `a - b - c`: `a` and `c` only bootstrap to `b`, so anything `c`
/// receives was relayed by `b`. `b` and `c` answer every mempool message as accepted.
struct Line {
    a_keypair: Keypair,
    a_tx: mpsc::Sender<GossipEvent<SnapchainValidatorContext>>,
    b_peer: libp2p::PeerId,
    b_system_rx: Option<mpsc::Receiver<SystemMessage>>,
    c_metrics: crate::network::mesh::metrics::GossipMetrics,
    c_system_rx: mpsc::Receiver<SystemMessage>,
}

async fn start_line(port_offset: u32, configure_b: impl FnOnce(&mut SnapchainGossip)) -> Line {
    let addr = |offset: u32| {
        let port = BASE_PORT_FOR_TEST + port_offset + offset;
        format!("/ip4/{HOST_FOR_TEST}/udp/{port}/quic-v1")
    };
    let (a_addr, b_addr, c_addr) = (addr(0), addr(1), addr(2));
    let config = |address: &String, bootstrap: &String| {
        Config::new(address.clone(), bootstrap.clone())
            .with_contact_info_interval(Duration::from_millis(100))
            .with_bootstrap_reconnect_interval(Duration::from_millis(200))
    };
    let keypairs = [
        Keypair::generate(),
        Keypair::generate(),
        Keypair::generate(),
    ];
    let peer_id =
        |keypair: &Keypair| libp2p::identity::PublicKey::from(keypair.public()).to_peer_id();

    let (a_system_tx, a_system_rx) = mpsc::channel::<SystemMessage>(100);
    let (b_system_tx, b_system_rx) = mpsc::channel::<SystemMessage>(100);
    let (c_system_tx, c_system_rx) = mpsc::channel::<SystemMessage>(100);
    let mut nodes = vec![];
    for (keypair, address, bootstrap, system_tx) in [
        (&keypairs[0], &a_addr, &b_addr, a_system_tx),
        (&keypairs[1], &b_addr, &"".to_string(), b_system_tx),
        (&keypairs[2], &c_addr, &b_addr, c_system_tx),
    ] {
        nodes.push(
            SnapchainGossip::create(
                keypair.clone(),
                &config(address, bootstrap),
                Some(system_tx),
                false,
                FarcasterNetwork::Devnet,
                statsd_client(),
            )
            .await
            .unwrap(),
        );
    }
    configure_b(&mut nodes[1]);
    let a_tx = nodes[0].tx.clone();
    let c_metrics = nodes[2].metrics();
    for mut node in nodes {
        tokio::spawn(async move { node.start().await });
    }
    spawn_mempool_verdicts(a_system_rx, vec![]);
    Line {
        a_keypair: keypairs[0].clone(),
        a_tx,
        b_peer: peer_id(&keypairs[1]),
        b_system_rx: Some(b_system_rx),
        c_metrics,
        c_system_rx,
    }
}

impl Line {
    /// Consensus-topic messages `c` has received from `b`, as of the last metrics refresh.
    fn consensus_relayed_to_c(&self) -> u64 {
        self.c_metrics
            .rates_for(&self.b_peer, &[crate::network::gossip::CONSENSUS_TOPIC])
            .first()
            .map_or(0, |(_, rate)| rate.total_msgs)
    }

    /// Publishes full proposals from `a` every 200ms until `c` has received a consensus
    /// message relayed by `b` or `deadline` passes. Returns whether one arrived.
    async fn full_proposals_reach_c(
        &self,
        proposal: FullProposal,
        since: u64,
        deadline: Duration,
    ) -> bool {
        let a_tx = self.a_tx.clone();
        let publisher = tokio::spawn(async move {
            while a_tx
                .send(GossipEvent::BroadcastFullProposal(proposal.clone()))
                .await
                .is_ok()
            {
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        });
        let end = tokio::time::Instant::now() + deadline;
        let mut reached = false;
        while tokio::time::Instant::now() < end {
            if self.consensus_relayed_to_c() > since {
                reached = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        publisher.abort();
        reached
    }
}

/// `b` doesn't relay a consensus-topic message it couldn't use, such as a malformed full
/// proposal. Before, anything on a non-mempool topic was relayed once it decoded.
#[tokio::test]
#[serial]
async fn test_invalid_consensus_gossip_is_not_relayed() {
    let mut line = start_line(70, |_| {}).await;
    let b_system_rx = line.b_system_rx.take().unwrap();
    tokio::spawn(async move {
        let mut b_system_rx = b_system_rx;
        while b_system_rx.recv().await.is_some() {}
    });

    let valid = full_proposal_from(&line.a_keypair);
    assert!(
        line.full_proposals_reach_c(valid.clone(), 0, Duration::from_secs(15))
            .await,
        "b did not relay a valid full proposal"
    );
    // Let the last valid proposal's relay land in the counters before taking the baseline.
    tokio::time::sleep(Duration::from_millis(600)).await;
    let baseline = line.consensus_relayed_to_c();

    let malformed = FullProposal {
        height: None,
        ..valid
    };
    assert!(
        !line
            .full_proposals_reach_c(malformed, baseline, Duration::from_secs(4))
            .await,
        "b relayed a malformed full proposal"
    );
}

/// `b` drops a mempool-topic message far larger than any valid user message before decoding
/// it, so it never reaches the mempool or `c`.
#[tokio::test]
#[serial]
async fn test_oversized_mempool_gossip_is_not_relayed() {
    let mut line = start_line(80, |_| {}).await;
    spawn_mempool_verdicts(line.b_system_rx.take().unwrap(), vec![]);

    let normal = messages_factory::casts::create_cast_add(789, "normal", None, None);
    assert!(
        publish_until_received(
            line.a_tx.clone(),
            &mut line.c_system_rx,
            normal,
            Duration::from_secs(15)
        )
        .await,
        "c did not receive a normal mempool message"
    );

    let oversized =
        messages_factory::casts::create_cast_add(789, &"x".repeat(300 * 1024), None, None);
    assert!(
        oversized.encode_to_vec().len() > 256 * 1024,
        "test message is not oversized"
    );
    assert!(
        !publish_until_received(
            line.a_tx.clone(),
            &mut line.c_system_rx,
            oversized,
            Duration::from_secs(5)
        )
        .await,
        "c received an oversized mempool message"
    );
}

/// With consensus publishers configured, `b` neither delivers nor relays a consensus message
/// from a peer outside the set, even one validly signed by its author. Mempool gossip, which
/// anyone may publish, still flows.
#[tokio::test]
#[serial]
async fn test_consensus_gossip_from_non_validators_is_dropped() {
    let validator = libp2p::PeerId::random();
    let mut line = start_line(90, |b| {
        b.set_consensus_publishers(std::collections::HashSet::from([validator]))
    })
    .await;
    let mut b_system_rx = line.b_system_rx.take().unwrap();

    let cast = messages_factory::casts::create_cast_add(789, "open topic", None, None);
    let (b_mempool_tx, b_mempool_rx) = mpsc::channel(100);
    spawn_mempool_verdicts(b_mempool_rx, vec![]);
    let consensus_delivered = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counter = consensus_delivered.clone();
    tokio::spawn(async move {
        while let Some(message) = b_system_rx.recv().await {
            match message {
                SystemMessage::Mempool(_) => {
                    let _ = b_mempool_tx.send(message).await;
                }
                SystemMessage::MalachiteNetwork(
                    _,
                    MalachiteNetworkEvent::Message(Channel::ProposalParts, ..),
                ) => {
                    counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                }
                _ => {}
            }
        }
    });
    assert!(
        publish_until_received(
            line.a_tx.clone(),
            &mut line.c_system_rx,
            cast,
            Duration::from_secs(15)
        )
        .await,
        "c did not receive mempool gossip relayed by b"
    );

    let own = full_proposal_from(&line.a_keypair);
    assert!(
        !line
            .full_proposals_reach_c(own, 0, Duration::from_secs(4))
            .await,
        "b relayed a full proposal from a peer outside the validator set"
    );
    assert_eq!(
        consensus_delivered.load(std::sync::atomic::Ordering::Relaxed),
        0,
        "b delivered a full proposal from a peer outside the validator set"
    );
}
