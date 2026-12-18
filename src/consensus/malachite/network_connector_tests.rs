#[cfg(test)]
mod tests {
    use crate::consensus::malachite::network_connector::{
        MalachiteNetworkConnector, NetworkConnectorArgs,
    };
    use crate::consensus::malachite::snapchain_codec::SnapchainCodec;
    use crate::core::types::SnapchainValidatorContext;
    use crate::utils::statsd_wrapper::StatsdClientWrapper;
    use informalsystems_malachitebft_engine::network::{NetworkEvent, NetworkMsg, Subscriber};
    use informalsystems_malachitebft_engine::util::output_port::{
        OutputPort, OutputPortSubscriberTrait,
    };
    use informalsystems_malachitebft_network::{Event, PeerIdExt};
    use informalsystems_malachitebft_sync::PeerId;
    use ractor::{Actor, ActorProcessingErr, ActorRef};
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;
    use tokio::sync::mpsc;

    type TestEvent = NetworkEvent<SnapchainValidatorContext>;

    struct SinkMsg(TestEvent);

    impl From<TestEvent> for SinkMsg {
        fn from(event: TestEvent) -> Self {
            SinkMsg(event)
        }
    }

    /// Stands in for a shard's consensus actor: forwards everything it receives to a channel.
    struct EventSink;

    #[ractor::async_trait]
    impl Actor for EventSink {
        type Msg = SinkMsg;
        type State = mpsc::UnboundedSender<TestEvent>;
        type Arguments = mpsc::UnboundedSender<TestEvent>;

        async fn pre_start(
            &self,
            _myself: ActorRef<SinkMsg>,
            args: Self::Arguments,
        ) -> Result<Self::State, ActorProcessingErr> {
            Ok(args)
        }

        async fn handle(
            &self,
            _myself: ActorRef<SinkMsg>,
            msg: SinkMsg,
            state: &mut Self::State,
        ) -> Result<(), ActorProcessingErr> {
            let _ = state.send(msg.0);
            Ok(())
        }
    }

    /// Subscribes `sink` to the output port with a slow converter, so the port's forwarding task
    /// falls behind a burst the way it does on a busy node during startup.
    struct SlowSubscriber {
        sink: ActorRef<SinkMsg>,
    }

    impl OutputPortSubscriberTrait<TestEvent> for SlowSubscriber {
        fn subscribe_to_port(&self, port: &OutputPort<TestEvent>) {
            let first = AtomicBool::new(true);
            port.subscribe(self.sink.clone(), move |event| {
                let stall = if first.swap(false, Ordering::SeqCst) {
                    Duration::from_millis(300)
                } else {
                    Duration::from_millis(2)
                };
                std::thread::sleep(stall);
                Some(SinkMsg(event))
            });
        }
    }

    impl Subscriber<TestEvent> for SlowSubscriber {
        fn send(&self, msg: TestEvent) {
            let _ = self.sink.cast(SinkMsg(msg));
        }
    }

    async fn spawn_connector() -> ActorRef<NetworkMsg<SnapchainValidatorContext>> {
        let (gossip_tx, _gossip_rx) = mpsc::channel(100);
        let args = NetworkConnectorArgs {
            gossip_tx,
            peer_id: PeerId::from_libp2p(&libp2p::PeerId::random()),
            statsd: StatsdClientWrapper::new(
                cadence::StatsdClient::builder("", cadence::NopMetricSink {}).build(),
                true,
            ),
            sync_peers: None,
        };
        MalachiteNetworkConnector::spawn(SnapchainCodec, args)
            .await
            .unwrap()
    }

    /// The gossip layer announces each listen address exactly once at startup, and a shard's
    /// consensus only starts when it sees that announcement. A burst of events right behind it
    /// must not be able to push it out of the connector's bounded output port.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn listening_event_survives_a_burst_of_events() {
        let connector = spawn_connector().await;
        let (sink_tx, mut sink_rx) = mpsc::unbounded_channel();
        let (sink, _) = Actor::spawn(None, EventSink, sink_tx).await.unwrap();
        connector
            .cast(NetworkMsg::Subscribe(Box::new(SlowSubscriber { sink })))
            .unwrap();
        // Let the connector register the subscription, then occupy the port's forwarding task
        // with one event so the burst below finds it busy, as on a node that is still booting.
        tokio::time::sleep(Duration::from_millis(50)).await;
        let warmup = PeerId::from_libp2p(&libp2p::PeerId::random());
        connector
            .cast(NetworkMsg::NewEvent(Event::PeerConnected(warmup)))
            .unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;

        let listen_addr: libp2p::Multiaddr = "/ip4/127.0.0.1/udp/3382/quic-v1".parse().unwrap();
        connector
            .cast(NetworkMsg::NewEvent(Event::Listening(listen_addr.clone())))
            .unwrap();
        for _ in 0..500 {
            let peer = PeerId::from_libp2p(&libp2p::PeerId::random());
            connector
                .cast(NetworkMsg::NewEvent(Event::PeerConnected(peer)))
                .unwrap();
        }

        let saw_listening = tokio::time::timeout(Duration::from_secs(5), async {
            while let Some(event) = sink_rx.recv().await {
                if let NetworkEvent::Listening(addr) = event {
                    return Some(addr);
                }
            }
            None
        })
        .await;

        assert_eq!(saw_listening, Ok(Some(listen_addr)));
    }
}
