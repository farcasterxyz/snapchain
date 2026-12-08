use crate::core::types::{Shardable, SnapchainValidatorContext};
use crate::network::gossip::GossipEvent;
use crate::utils::statsd_wrapper::StatsdClientWrapper;
use async_trait::async_trait;
use informalsystems_malachitebft_core_consensus::SignedConsensusMsg;
use informalsystems_malachitebft_engine::consensus::ConsensusCodec;
use informalsystems_malachitebft_engine::network::{NetworkEvent, NetworkMsg as Msg, Status};
use informalsystems_malachitebft_engine::sync::SyncCodec;
use informalsystems_malachitebft_engine::util::output_port::OutputPort;
use informalsystems_malachitebft_engine::util::streaming::StreamMessage;
use informalsystems_malachitebft_network::PeerId as MalachitePeerId;
use informalsystems_malachitebft_network::{Channel, Event};
use informalsystems_malachitebft_sync::{self as sync, RawMessage};
use libp2p::request_response;
use libp2p::Multiaddr;
use ractor::concurrency::JoinHandle;
use ractor::{Actor, ActorProcessingErr, ActorRef};
use std::collections::{HashMap, HashSet};
use std::time::Duration;
use tokio::sync::{mpsc, oneshot};
use tracing::{debug, error, info, trace};

/// How often a listen address is re-announced to the shard's consensus actor until it starts.
const LISTENING_RESEND_INTERVAL: Duration = Duration::from_secs(1);

pub type MalachiteNetworkActorMsg = Msg<SnapchainValidatorContext>;
pub type MalachiteNetworkEvent = Event;

pub struct MalachiteNetworkConnector<Codec> {
    pub codec: Codec,
}

pub struct NetworkConnectorState {
    peer_id: MalachitePeerId,
    output_port: OutputPort<NetworkEvent<SnapchainValidatorContext>>,
    inbound_requests: HashMap<sync::InboundRequestId, request_response::InboundRequestId>,
    outbound_requests: HashMap<sync::OutboundRequestId, request_response::OutboundRequestId>,
    gossip_tx: mpsc::Sender<GossipEvent<SnapchainValidatorContext>>,
    statsd: StatsdClientWrapper,
    sync_peers: Option<HashSet<MalachitePeerId>>,
    listen_addrs: HashSet<Multiaddr>,
    listening_resends: Vec<JoinHandle<()>>,
}

pub struct NetworkConnectorArgs {
    pub gossip_tx: mpsc::Sender<GossipEvent<SnapchainValidatorContext>>,
    pub peer_id: MalachitePeerId,
    pub statsd: StatsdClientWrapper,
    /// Peers whose statuses are passed to sync, which only requests values from peers it has a
    /// status for. `None` passes every peer's status.
    pub sync_peers: Option<HashSet<MalachitePeerId>>,
}

impl<Codec> MalachiteNetworkConnector<Codec>
where
    Codec: ConsensusCodec<SnapchainValidatorContext> + SyncCodec<SnapchainValidatorContext>,
{
    pub fn new(codec: Codec) -> Self {
        Self { codec }
    }

    pub async fn spawn(
        codec: Codec,
        args: NetworkConnectorArgs,
    ) -> Result<ActorRef<Msg<SnapchainValidatorContext>>, ractor::SpawnErr> {
        let (actor_ref, _) = Actor::spawn(None, Self::new(codec), args).await?;
        Ok(actor_ref)
    }
}

#[async_trait]
impl<Codec> Actor for MalachiteNetworkConnector<Codec>
where
    Codec: ConsensusCodec<SnapchainValidatorContext> + SyncCodec<SnapchainValidatorContext>,
{
    type Msg = Msg<SnapchainValidatorContext>;
    type State = NetworkConnectorState;
    type Arguments = NetworkConnectorArgs;

    async fn pre_start(
        &self,
        _myself: ActorRef<Msg<SnapchainValidatorContext>>,
        args: NetworkConnectorArgs,
    ) -> Result<Self::State, ActorProcessingErr> {
        Ok(NetworkConnectorState {
            output_port: OutputPort::with_capacity(100),
            gossip_tx: args.gossip_tx.clone(),
            inbound_requests: HashMap::new(),
            outbound_requests: HashMap::new(),
            peer_id: args.peer_id,
            statsd: args.statsd,
            sync_peers: args.sync_peers,
            listen_addrs: HashSet::new(),
            listening_resends: Vec::new(),
        })
    }

    async fn post_start(
        &self,
        _myself: ActorRef<Msg<SnapchainValidatorContext>>,
        _state: &mut Self::State,
    ) -> Result<(), ActorProcessingErr> {
        Ok(())
    }

    async fn handle(
        &self,
        myself: ActorRef<Msg<SnapchainValidatorContext>>,
        msg: Msg<SnapchainValidatorContext>,
        state: &mut Self::State,
    ) -> Result<(), ActorProcessingErr> {
        let NetworkConnectorState {
            output_port,
            gossip_tx,
            inbound_requests,
            outbound_requests,
            statsd,
            peer_id: _,
            sync_peers,
            listen_addrs,
            listening_resends,
        } = state;

        match msg {
            Msg::Subscribe(subscriber) => {
                subscriber.subscribe_to_port(output_port);
                info!("consensus_trace: Subscribed to port");
            }

            Msg::Publish(msg) => {
                stop_listening_resends(listening_resends);
                match msg {
                    SignedConsensusMsg::Vote(vote) => {
                        gossip_tx
                            .send(GossipEvent::BroadcastSignedVote(vote))
                            .await?;
                    }
                    SignedConsensusMsg::Proposal(proposal) => {
                        gossip_tx
                            .send(GossipEvent::BroadcastSignedProposal(proposal))
                            .await?;
                    }
                }
            }

            Msg::PublishProposalPart(msg) => {
                stop_listening_resends(listening_resends);
                if let Some(full_proposal) = msg.content.as_data() {
                    gossip_tx
                        .send(GossipEvent::BroadcastFullProposal(full_proposal.clone()))
                        .await?;
                } else {
                    error!("Could not map proposal part to full proposal for gossip");
                }
            }

            Msg::BroadcastStatus(status) => {
                let status = sync::Status {
                    peer_id: state.peer_id,
                    height: status.height,
                    history_min_height: status.history_min_height,
                };
                gossip_tx.send(GossipEvent::BroadcastStatus(status)).await?
            }

            Msg::OutgoingRequest(peer_id, request, reply_to) => {
                let (tx, rx) = oneshot::channel();
                statsd.count_with_shard(request.shard_id(), "sync.request_sent", 1, vec![]);
                gossip_tx
                    .send(GossipEvent::SyncRequest(peer_id, request, tx))
                    .await?;
                let request_id = rx.await?;
                outbound_requests
                    .insert(sync::OutboundRequestId::new(request_id), request_id.clone());
                statsd.gauge(
                    "sync.pending_outbound_requests",
                    outbound_requests.len() as u64,
                    vec![],
                );
                reply_to.send(sync::OutboundRequestId::new(request_id))?;
            }

            Msg::OutgoingResponse(request_id, response) => {
                let request_id = inbound_requests.remove(&request_id);
                statsd.gauge(
                    "sync.pending_inbound_requests",
                    inbound_requests.len() as u64,
                    vec![],
                );
                if let Some(request_id) = request_id {
                    gossip_tx
                        .send(GossipEvent::SyncReply(request_id, response))
                        .await?;
                } else {
                    error!("Unknown request ID in response: {:?}", request_id);
                }
            }

            Msg::NewEvent(Event::Listening(addr)) => {
                output_port.send(NetworkEvent::Listening(addr.clone()));
                if listen_addrs.insert(addr.clone()) {
                    info!("consensus_trace: Sent listening on {addr}");
                    // The gossip layer announces each address once, and a shard's consensus
                    // starts only on seeing it. The output port is bounded and drops its oldest
                    // events when a subscriber lags behind a startup burst, so keep announcing
                    // until the shard starts publishing. Repeats are no-ops for a started shard.
                    let resend = addr.clone();
                    listening_resends.push(
                        myself.send_interval(LISTENING_RESEND_INTERVAL, move || {
                            Msg::NewEvent(Event::Listening(resend.clone()))
                        }),
                    );
                }
            }

            Msg::NewEvent(Event::PeerConnected(peer_id)) => {
                // peers.insert(peer_id);
                output_port.send(NetworkEvent::PeerConnected(peer_id));
            }

            Msg::NewEvent(Event::PeerDisconnected(peer_id)) => {
                // peers.remove(&peer_id);
                output_port.send(NetworkEvent::PeerDisconnected(peer_id));
            }

            Msg::NewEvent(Event::Message(Channel::Consensus, from, data)) => {
                let msg = match self.codec.decode(data) {
                    Ok(msg) => msg,
                    Err(e) => {
                        error!(%from, "Failed to decode gossip message: {e:?}");
                        return Ok(());
                    }
                };

                let event = match msg {
                    SignedConsensusMsg::Vote(vote) => NetworkEvent::Vote(from, vote),
                    SignedConsensusMsg::Proposal(proposal) => {
                        debug!("Received proposal from network");
                        NetworkEvent::Proposal(from, proposal)
                    }
                };

                output_port.send(event);
            }

            Msg::NewEvent(Event::Message(Channel::ProposalParts, from, data)) => {
                debug!("Received proposal parts from network");
                let msg: StreamMessage<<SnapchainValidatorContext as informalsystems_malachitebft_core_types::Context>::ProposalPart> = match self.codec.decode(data) {
                    Ok(stream_msg) => stream_msg,
                    Err(e) => {
                        error!(%from, "Failed to decode stream message: {e:?}");
                        return Ok(());
                    }
                };

                trace!(
                    %from,
                    stream_id = %msg.stream_id,
                    sequence = %msg.sequence,
                    "Received proposal part"
                );

                output_port.send(NetworkEvent::ProposalPart(from, msg));
            }

            Msg::NewEvent(Event::Message(Channel::Sync, from, data)) => {
                let status: sync::Status<SnapchainValidatorContext> = match self.codec.decode(data)
                {
                    Ok(status) => status,
                    Err(e) => {
                        error!(%from, "Failed to decode status message: {e:?}");
                        return Ok(());
                    }
                };

                // We don't need this check because we're using gossip and not broadcast
                // if from != status.peer_id {
                //     error!(%from, %status.peer_id, "Mismatched peer ID in status message");
                //     return Ok(());
                // }

                trace!(%from, height = %status.height, "Received status");

                // `status.peer_id` can claim any peer, but sync requests go over a direct
                // connection to that peer, so a forged status cannot redirect them.
                if sync_peers
                    .as_ref()
                    .is_some_and(|peers| !peers.contains(&status.peer_id))
                {
                    debug!(peer_id = %status.peer_id, "Ignoring status from a peer outside the sync peer set");
                    return Ok(());
                }

                output_port.send(NetworkEvent::Status(
                    status.peer_id,
                    Status::new(status.height, status.history_min_height),
                ));
            }

            Msg::NewEvent(Event::Sync(raw_msg)) => match raw_msg {
                RawMessage::Request {
                    request_id,
                    peer,
                    body,
                } => {
                    let request: sync::Request<SnapchainValidatorContext> =
                        match self.codec.decode(body) {
                            Ok(request) => request,
                            Err(e) => {
                                error!(%peer, "Failed to decode sync request: {e:?}");
                                return Ok(());
                            }
                        };

                    if let sync::Request::ValueRequest(request) = &request {
                        debug!(
                            peer_id = peer.to_string(),
                            request_id = request_id.to_string(),
                            height = request.height.to_string(),
                            "Received value sync request"
                        );
                    }

                    inbound_requests.insert(sync::InboundRequestId::new(request_id), request_id);
                    statsd.gauge(
                        "sync.pending_inbound_requests",
                        inbound_requests.len() as u64,
                        vec![],
                    );

                    output_port.send(NetworkEvent::Request(
                        sync::InboundRequestId::new(request_id),
                        peer,
                        request,
                    ));
                }

                RawMessage::Response {
                    request_id,
                    peer,
                    body,
                } => {
                    let response: sync::Response<SnapchainValidatorContext> =
                        match self.codec.decode(body) {
                            Ok(response) => response,
                            Err(e) => {
                                error!(%peer, "Failed to decode sync response: {e:?}");
                                return Ok(());
                            }
                        };

                    if let sync::Response::ValueResponse(response) = &response {
                        debug!(
                            peer_id = peer.to_string(),
                            request_id = request_id.to_string(),
                            height = response.height.to_string(),
                            "Received value sync response"
                        );
                    }

                    statsd.count_with_shard(
                        response.shard_id(),
                        "sync.response_received",
                        1,
                        vec![],
                    );
                    outbound_requests.remove(&sync::OutboundRequestId::new(request_id));
                    statsd.gauge(
                        "sync.pending_outbound_requests",
                        outbound_requests.len() as u64,
                        vec![],
                    );

                    output_port.send(NetworkEvent::Response(
                        sync::OutboundRequestId::new(request_id),
                        peer,
                        response,
                    ));
                }
            },

            Msg::GetState { reply: _ } => {
                // Unused

                // let number_peers = match state {
                //     State::Stopped => 0,
                //     State::Running { peers, .. } => peers.len(),
                // };
                // reply.send(number_peers)?;
            }
        }

        Ok(())
    }

    async fn post_stop(
        &self,
        _myself: ActorRef<Msg<SnapchainValidatorContext>>,
        _state: &mut Self::State,
    ) -> Result<(), ActorProcessingErr> {
        Ok(())
    }
}

fn stop_listening_resends(listening_resends: &mut Vec<JoinHandle<()>>) {
    for handle in listening_resends.drain(..) {
        handle.abort();
    }
}
