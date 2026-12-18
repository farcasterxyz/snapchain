//! Accepts connections for the public gRPC and HTTP APIs.
//!
//! Each listener caps its connections in total and per client IP, closes connections that
//! have had no request in flight for `idle_timeout_secs`, and keeps accepting through
//! accept errors such as running out of file descriptors. At a cap, the least recently
//! used idle connection is closed to admit the new one; if every connection has a request
//! in flight, the new connection is refused.
//!
//! A connection is idle when no request is in flight, so HTTP/2 pings and other traffic
//! that isn't a request don't keep it open. The servers mark requests with
//! [`GuardedStream::begin_request`] (HTTP/1) or [`TrackRequests`] (gRPC).

use crate::utils::statsd_wrapper::StatsdClientWrapper;
use bytes::Bytes;
use futures::future::BoxFuture;
use futures::task::AtomicWaker;
use futures::Stream;
use hyper::body::{Body, Frame, SizeHint};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::future::Future;
use std::io;
use std::net::{IpAddr, Ipv6Addr, SocketAddr};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::Sleep;
use tracing::{debug, warn};

#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct Config {
    /// Most open connections per listener. Lowered at startup to fit the file
    /// descriptor limit; see [`Config::effective_max_connections`].
    pub max_connections: usize,
    /// Most open connections per client IPv4 address or IPv6 /64.
    pub max_connections_per_ip: usize,
    /// Exempt loopback clients from `max_connections_per_ip`. A reverse proxy on the same
    /// host connects from loopback on behalf of all of its clients, so it would otherwise
    /// get one client's share. `max_connections` still applies to them.
    #[serde(default = "exempt_loopback_by_default")]
    pub exempt_loopback_from_ip_limit: bool,
    /// Close a connection after this long with no request in flight.
    pub idle_timeout_secs: u64,
    /// Fail a gRPC request whose body hasn't fully arrived this long after it started.
    pub request_body_timeout_secs: u64,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            max_connections: 2048,
            max_connections_per_ip: 128,
            exempt_loopback_from_ip_limit: exempt_loopback_by_default(),
            idle_timeout_secs: 30,
            request_body_timeout_secs: 30,
        }
    }
}

fn exempt_loopback_by_default() -> bool {
    true
}

/// Fraction of the file descriptor limit one listener may use. The gRPC and HTTP
/// listeners together get half; RocksDB, gossip and outbound clients keep the rest.
const FD_SHARE_PER_LISTENER: u64 = 4;

/// Floor for the per-listener cap, so a very low fd limit still leaves the API usable.
const MIN_CONNECTIONS: usize = 16;

/// Wait before accepting again after an accept error, so a persistent error such as
/// EMFILE doesn't spin the accept loop.
const ACCEPT_ERROR_BACKOFF: Duration = Duration::from_millis(100);

impl Config {
    /// `max_connections`, lowered so one listener uses at most a quarter of the process's
    /// file descriptor limit.
    pub fn effective_max_connections(&self, fd_limit: u64) -> usize {
        let fd_share = (fd_limit / FD_SHARE_PER_LISTENER).min(usize::MAX as u64) as usize;
        self.max_connections.min(fd_share).max(MIN_CONNECTIONS)
    }

    pub fn idle_timeout(&self) -> Duration {
        Duration::from_secs(self.idle_timeout_secs)
    }

    pub fn request_body_timeout(&self) -> Duration {
        Duration::from_secs(self.request_body_timeout_secs)
    }
}

/// Why a connection was closed or refused, for logs and metrics.
#[derive(Clone, Copy, Debug)]
enum Reason {
    Idle,
    Limit,
    IpLimit,
    FdPressure,
}

impl Reason {
    fn as_str(self) -> &'static str {
        match self {
            Reason::Idle => "idle",
            Reason::Limit => "limit",
            Reason::IpLimit => "ip_limit",
            Reason::FdPressure => "fd_pressure",
        }
    }
}

struct ConnState {
    id: u64,
    client: IpAddr,
    epoch: Instant,
    in_flight: AtomicUsize,
    last_active_us: AtomicU64,
    closed: AtomicBool,
    read_waker: AtomicWaker,
}

impl ConnState {
    fn touch(&self) {
        let now = self.epoch.elapsed().as_micros() as u64;
        self.last_active_us.store(now, Ordering::Relaxed);
    }

    fn idle_for(&self, now_us: u64) -> Option<u64> {
        if self.in_flight.load(Ordering::Acquire) > 0 || self.closed.load(Ordering::Acquire) {
            return None;
        }
        Some(now_us.saturating_sub(self.last_active_us.load(Ordering::Relaxed)))
    }

    /// Makes the next read return end-of-file, so the server closes the connection.
    /// Writes still go through, so a response being written isn't cut off.
    fn close(&self) {
        self.closed.store(true, Ordering::Release);
        self.read_waker.wake();
    }
}

#[derive(Default)]
struct Connections {
    by_id: HashMap<u64, Arc<ConnState>>,
    per_client: HashMap<IpAddr, usize>,
    next_id: u64,
}

impl Connections {
    fn remove(&mut self, id: u64) -> Option<Arc<ConnState>> {
        let conn = self.by_id.remove(&id)?;
        if let Some(count) = self.per_client.get_mut(&conn.client) {
            *count -= 1;
            if *count == 0 {
                self.per_client.remove(&conn.client);
            }
        }
        Some(conn)
    }

    fn least_recently_used_idle(&self, client: Option<IpAddr>, now_us: u64) -> Option<u64> {
        self.by_id
            .values()
            .filter(|conn| client.is_none_or(|client| conn.client == client))
            .filter_map(|conn| conn.idle_for(now_us).map(|idle| (idle, conn.id)))
            // Longest idle first; among equals, the oldest connection.
            .max_by_key(|(idle, id)| (*idle, std::cmp::Reverse(*id)))
            .map(|(_, id)| id)
    }
}

struct Tracker {
    name: &'static str,
    epoch: Instant,
    max_connections: usize,
    max_per_client: usize,
    exempt_loopback: bool,
    idle_timeout: Duration,
    connections: Mutex<Connections>,
    statsd: Option<StatsdClientWrapper>,
}

impl Tracker {
    fn now_us(&self) -> u64 {
        self.epoch.elapsed().as_micros() as u64
    }

    fn admit(&self, remote: SocketAddr) -> Result<Arc<ConnState>, Reason> {
        let client = client_key(remote.ip());
        let per_client_limit = !(self.exempt_loopback && remote.ip().to_canonical().is_loopback());
        let now_us = self.now_us();
        let mut evicted = Vec::new();
        let mut conns = self.connections.lock().unwrap();
        let admitted = 'admit: {
            if per_client_limit
                && conns.per_client.get(&client).copied().unwrap_or(0) >= self.max_per_client
            {
                match conns.least_recently_used_idle(Some(client), now_us) {
                    Some(id) => evicted.extend(conns.remove(id).map(|c| (c, Reason::IpLimit))),
                    None => break 'admit Err(Reason::IpLimit),
                }
            }
            if conns.by_id.len() >= self.max_connections {
                match conns.least_recently_used_idle(None, now_us) {
                    Some(id) => evicted.extend(conns.remove(id).map(|c| (c, Reason::Limit))),
                    None => break 'admit Err(Reason::Limit),
                }
            }
            conns.next_id += 1;
            let conn = Arc::new(ConnState {
                id: conns.next_id,
                client,
                epoch: self.epoch,
                in_flight: AtomicUsize::new(0),
                last_active_us: AtomicU64::new(now_us),
                closed: AtomicBool::new(false),
                read_waker: AtomicWaker::new(),
            });
            conns.by_id.insert(conn.id, conn.clone());
            *conns.per_client.entry(client).or_default() += 1;
            Ok(conn)
        };
        drop(conns);
        for (conn, reason) in evicted {
            self.closed(&conn, reason);
        }
        admitted
    }

    fn release(&self, id: u64) {
        self.connections.lock().unwrap().remove(id);
    }

    fn close_least_recently_used_idle(&self, reason: Reason) {
        let now_us = self.now_us();
        let conn = {
            let mut conns = self.connections.lock().unwrap();
            conns
                .least_recently_used_idle(None, now_us)
                .and_then(|id| conns.remove(id))
        };
        if let Some(conn) = conn {
            self.closed(&conn, reason);
        }
    }

    fn close_idle(&self) -> usize {
        let now_us = self.now_us();
        let idle_us = self.idle_timeout.as_micros() as u64;
        let (expired, open) = {
            let mut conns = self.connections.lock().unwrap();
            let ids: Vec<u64> = conns
                .by_id
                .values()
                .filter(|conn| conn.idle_for(now_us).is_some_and(|idle| idle >= idle_us))
                .map(|conn| conn.id)
                .collect();
            let expired: Vec<_> = ids.into_iter().filter_map(|id| conns.remove(id)).collect();
            (expired, conns.by_id.len())
        };
        for conn in &expired {
            self.closed(conn, Reason::Idle);
        }
        open
    }

    fn closed(&self, conn: &ConnState, reason: Reason) {
        conn.close();
        debug!(
            listener = self.name,
            client = %conn.client,
            reason = reason.as_str(),
            "Closing API connection"
        );
        self.count("api.connections_closed", reason);
    }

    fn count(&self, key: &str, reason: Reason) {
        if let Some(statsd) = &self.statsd {
            statsd.count(
                key,
                1,
                vec![("listener", self.name), ("reason", reason.as_str())],
            );
        }
    }
}

/// Groups IPv6 clients by /64, the smallest block a client is usually assigned.
fn client_key(ip: IpAddr) -> IpAddr {
    match ip {
        IpAddr::V4(_) => ip,
        IpAddr::V6(v6) => match v6.to_ipv4_mapped() {
            Some(v4) => IpAddr::V4(v4),
            None => {
                let s = v6.segments();
                IpAddr::V6(Ipv6Addr::new(s[0], s[1], s[2], s[3], 0, 0, 0, 0))
            }
        },
    }
}

fn is_fd_exhaustion(e: &io::Error) -> bool {
    use nix::errno::Errno;
    e.raw_os_error().is_some_and(|code| {
        [Errno::EMFILE, Errno::ENFILE, Errno::ENOBUFS, Errno::ENOMEM]
            .iter()
            .any(|errno| *errno as i32 == code)
    })
}

/// Errors about one incoming connection that don't affect the listener.
fn is_connection_error(e: &io::Error) -> bool {
    matches!(
        e.kind(),
        io::ErrorKind::ConnectionAborted
            | io::ErrorKind::ConnectionRefused
            | io::ErrorKind::ConnectionReset
            | io::ErrorKind::Interrupted
    )
}

pub struct ApiListener {
    listener: TcpListener,
    tracker: Arc<Tracker>,
    last_error_log: Option<Instant>,
}

impl ApiListener {
    /// `config.max_connections` is used as given; callers apply
    /// [`Config::effective_max_connections`] first.
    pub fn new(
        listener: TcpListener,
        config: &Config,
        name: &'static str,
        statsd: Option<StatsdClientWrapper>,
    ) -> Self {
        let tracker = Arc::new(Tracker {
            name,
            epoch: Instant::now(),
            max_connections: config.max_connections.max(1),
            max_per_client: config.max_connections_per_ip.max(1),
            exempt_loopback: config.exempt_loopback_from_ip_limit,
            idle_timeout: config.idle_timeout(),
            connections: Mutex::new(Connections::default()),
            statsd,
        });
        spawn_idle_sweeper(Arc::downgrade(&tracker));
        Self {
            listener,
            tracker,
            last_error_log: None,
        }
    }

    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.listener.local_addr()
    }

    /// How long a connection may go without a request in flight.
    pub fn idle_timeout(&self) -> Duration {
        self.tracker.idle_timeout
    }

    /// Waits for the next admitted connection. Accept errors are logged and retried
    /// rather than returned, so an accept loop never has a reason to stop.
    pub async fn accept(&mut self) -> GuardedStream {
        loop {
            match self.listener.accept().await {
                Ok((stream, remote_addr)) => match self.tracker.admit(remote_addr) {
                    Ok(state) => {
                        let _ = stream.set_nodelay(true);
                        return GuardedStream {
                            inner: stream,
                            remote_addr,
                            info: ConnectionInfo { state, remote_addr },
                            tracker: self.tracker.clone(),
                        };
                    }
                    Err(reason) => {
                        debug!(
                            listener = self.tracker.name,
                            client = %remote_addr.ip(),
                            reason = reason.as_str(),
                            "Refusing API connection"
                        );
                        self.tracker.count("api.connections_refused", reason);
                    }
                },
                Err(e) if is_connection_error(&e) => {}
                Err(e) => {
                    let fd_exhaustion = is_fd_exhaustion(&e);
                    if fd_exhaustion {
                        self.tracker
                            .close_least_recently_used_idle(Reason::FdPressure);
                    }
                    if self
                        .last_error_log
                        .is_none_or(|at| at.elapsed() >= Duration::from_secs(1))
                    {
                        self.last_error_log = Some(Instant::now());
                        warn!(
                            listener = self.tracker.name,
                            error = %e,
                            "Error accepting API connection, retrying"
                        );
                    }
                    if let Some(statsd) = &self.tracker.statsd {
                        let kind = if fd_exhaustion {
                            "fd_exhaustion"
                        } else {
                            "other"
                        };
                        statsd.count(
                            "api.accept_errors",
                            1,
                            vec![("listener", self.tracker.name), ("kind", kind)],
                        );
                    }
                    tokio::time::sleep(ACCEPT_ERROR_BACKOFF).await;
                }
            }
        }
    }

    /// The listener as a stream for tonic's `serve_with_incoming`. It never yields an
    /// error or ends, so the server never stops on its own.
    pub fn into_incoming(self) -> impl Stream<Item = Result<GuardedStream, io::Error>> {
        futures::stream::unfold(self, |mut listener| async move {
            let stream = listener.accept().await;
            Some((Ok(stream), listener))
        })
    }
}

fn spawn_idle_sweeper(tracker: Weak<Tracker>) {
    let interval = match tracker.upgrade() {
        Some(tracker) => {
            (tracker.idle_timeout / 4).clamp(Duration::from_millis(100), Duration::from_secs(1))
        }
        None => return,
    };
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(interval);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            ticker.tick().await;
            let Some(tracker) = tracker.upgrade() else {
                return;
            };
            let open = tracker.close_idle();
            if let Some(statsd) = &tracker.statsd {
                statsd.gauge(
                    "api.connections",
                    open as u64,
                    vec![("listener", tracker.name)],
                );
            }
        }
    });
}

/// Per-connection details, available to gRPC handlers and layers as a request extension.
#[derive(Clone)]
pub struct ConnectionInfo {
    state: Arc<ConnState>,
    remote_addr: SocketAddr,
}

impl ConnectionInfo {
    pub fn remote_addr(&self) -> SocketAddr {
        self.remote_addr
    }

    /// Marks a request in flight until the guard is dropped. The connection isn't closed
    /// as idle or evicted while any request is in flight.
    pub fn begin_request(&self) -> RequestGuard {
        self.state.in_flight.fetch_add(1, Ordering::AcqRel);
        self.state.touch();
        RequestGuard {
            state: self.state.clone(),
        }
    }
}

pub struct RequestGuard {
    state: Arc<ConnState>,
}

impl Drop for RequestGuard {
    fn drop(&mut self) {
        self.state.touch();
        self.state.in_flight.fetch_sub(1, Ordering::AcqRel);
    }
}

pub struct GuardedStream {
    inner: TcpStream,
    remote_addr: SocketAddr,
    info: ConnectionInfo,
    tracker: Arc<Tracker>,
}

impl GuardedStream {
    pub fn remote_addr(&self) -> SocketAddr {
        self.remote_addr
    }

    pub fn connection_info(&self) -> ConnectionInfo {
        self.info.clone()
    }

    pub fn begin_request(&self) -> RequestGuard {
        self.info.begin_request()
    }
}

impl Drop for GuardedStream {
    fn drop(&mut self) {
        self.tracker.release(self.info.state.id);
    }
}

impl tonic::transport::server::Connected for GuardedStream {
    type ConnectInfo = ConnectionInfo;

    fn connect_info(&self) -> Self::ConnectInfo {
        self.info.clone()
    }
}

impl AsyncRead for GuardedStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let state = &self.info.state;
        state.read_waker.register(cx.waker());
        if state.closed.load(Ordering::Acquire) {
            return Poll::Ready(Ok(()));
        }
        Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}

impl AsyncWrite for GuardedStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write(cx, buf)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

/// Wraps a gRPC service so each request stays in flight on its connection until the
/// response body ends, and fails a request whose body is still arriving after
/// `request_body_timeout`. Wrap every service added to the server.
#[derive(Clone)]
pub struct TrackRequests<S> {
    inner: S,
    request_body_timeout: Duration,
}

impl<S> TrackRequests<S> {
    pub fn new(inner: S, request_body_timeout: Duration) -> Self {
        Self {
            inner,
            request_body_timeout,
        }
    }
}

impl<S: tonic::server::NamedService> tonic::server::NamedService for TrackRequests<S> {
    const NAME: &'static str = S::NAME;
}

impl<S> tonic::codegen::Service<tonic::codegen::http::Request<tonic::body::BoxBody>>
    for TrackRequests<S>
where
    S: tonic::codegen::Service<
        tonic::codegen::http::Request<tonic::body::BoxBody>,
        Response = tonic::codegen::http::Response<tonic::body::BoxBody>,
    >,
    S::Future: Send + 'static,
{
    type Response = tonic::codegen::http::Response<tonic::body::BoxBody>;
    type Error = S::Error;
    type Future = BoxFuture<'static, Result<Self::Response, Self::Error>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(
        &mut self,
        request: tonic::codegen::http::Request<tonic::body::BoxBody>,
    ) -> Self::Future {
        let guard = request
            .extensions()
            .get::<ConnectionInfo>()
            .map(ConnectionInfo::begin_request);
        let timeout = self.request_body_timeout;
        let request = request.map(|body| tonic::body::boxed(DeadlineBody::new(body, timeout)));
        let response = self.inner.call(request);
        Box::pin(async move {
            let response = response.await?;
            Ok(response.map(|body| {
                tonic::body::boxed(TrackedBody {
                    inner: body,
                    _guard: guard,
                })
            }))
        })
    }
}

/// A response body that holds its request's [`RequestGuard`] until the body is dropped,
/// so a streaming response keeps its connection in use.
struct TrackedBody<B> {
    inner: B,
    _guard: Option<RequestGuard>,
}

impl<B: Body + Unpin> Body for TrackedBody<B> {
    type Data = B::Data;
    type Error = B::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        Pin::new(&mut self.inner).poll_frame(cx)
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.inner.size_hint()
    }
}

/// A request body that fails with `DEADLINE_EXCEEDED` if it hasn't ended within its
/// timeout, so a client can't hold a request open by sending its body slowly.
struct DeadlineBody {
    inner: tonic::body::BoxBody,
    deadline: Option<Pin<Box<Sleep>>>,
    timeout: Duration,
}

impl DeadlineBody {
    fn new(inner: tonic::body::BoxBody, timeout: Duration) -> Self {
        let deadline = (!inner.is_end_stream()).then(|| Box::pin(tokio::time::sleep(timeout)));
        Self {
            inner,
            deadline,
            timeout,
        }
    }
}

impl Body for DeadlineBody {
    type Data = Bytes;
    type Error = tonic::Status;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, tonic::Status>>> {
        let this = &mut *self;
        match Pin::new(&mut this.inner).poll_frame(cx) {
            Poll::Ready(None) => {
                this.deadline = None;
                Poll::Ready(None)
            }
            Poll::Ready(frame) => {
                if this.inner.is_end_stream() {
                    this.deadline = None;
                }
                Poll::Ready(frame)
            }
            Poll::Pending => {
                let expired = this
                    .deadline
                    .as_mut()
                    .is_some_and(|deadline| deadline.as_mut().poll(cx).is_ready());
                if !expired {
                    return Poll::Pending;
                }
                this.deadline = None;
                Poll::Ready(Some(Err(tonic::Status::deadline_exceeded(format!(
                    "request body not received within {}s",
                    this.timeout.as_secs()
                )))))
            }
        }
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.inner.size_hint()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn effective_max_connections_fits_the_fd_limit() {
        let config = Config::default();
        assert_eq!(config.effective_max_connections(65_535), 2048);
        assert_eq!(config.effective_max_connections(1024), 256);
        assert_eq!(config.effective_max_connections(20), MIN_CONNECTIONS);
    }

    fn tracker(max_connections: usize, max_per_client: usize) -> Tracker {
        Tracker {
            name: "test",
            epoch: Instant::now(),
            max_connections,
            max_per_client,
            exempt_loopback: true,
            idle_timeout: Duration::from_secs(30),
            connections: Mutex::new(Connections::default()),
            statsd: None,
        }
    }

    fn is_closed(conn: &ConnState) -> bool {
        conn.closed.load(Ordering::Acquire)
    }

    #[test]
    fn loopback_clients_are_exempt_from_the_per_ip_limit() {
        let tracker = tracker(4, 2);
        for proxy in ["127.0.0.1:40000", "[::1]:40000", "[::ffff:127.0.0.1]:40000"] {
            let proxy: SocketAddr = proxy.parse().unwrap();
            let conns: Vec<_> = (0..3).map(|_| tracker.admit(proxy).unwrap()).collect();
            assert!(
                conns.iter().all(|conn| !is_closed(conn)),
                "{proxy} was held to the per-IP limit"
            );
            for conn in &conns {
                tracker.release(conn.id);
            }
        }
    }

    #[test]
    fn loopback_clients_still_count_toward_the_total_limit() {
        let tracker = tracker(3, 2);
        let proxy: SocketAddr = "127.0.0.1:40000".parse().unwrap();
        let conns: Vec<_> = (0..3).map(|_| tracker.admit(proxy).unwrap()).collect();
        tracker.admit(proxy).unwrap();
        assert!(
            is_closed(&conns[0]),
            "the total limit didn't evict the oldest idle connection"
        );
        assert!(!is_closed(&conns[1]) && !is_closed(&conns[2]));
    }

    #[test]
    fn other_clients_are_held_to_the_per_ip_limit() {
        let tracker = tracker(4, 2);
        let client: SocketAddr = "192.0.2.1:40000".parse().unwrap();
        let conns: Vec<_> = (0..3).map(|_| tracker.admit(client).unwrap()).collect();
        assert!(
            is_closed(&conns[0]),
            "the per-IP limit didn't evict the oldest idle connection"
        );
    }

    #[test]
    fn ipv6_clients_are_grouped_by_slash_64() {
        let a: IpAddr = "2001:db8:1:2:aaaa::1".parse().unwrap();
        let b: IpAddr = "2001:db8:1:2:bbbb::2".parse().unwrap();
        let c: IpAddr = "2001:db8:1:3::1".parse().unwrap();
        assert_eq!(client_key(a), client_key(b));
        assert_ne!(client_key(a), client_key(c));

        let mapped: IpAddr = "::ffff:192.0.2.1".parse().unwrap();
        assert_eq!(client_key(mapped), "192.0.2.1".parse::<IpAddr>().unwrap());
    }

    #[tokio::test]
    async fn request_body_times_out_when_it_stalls() {
        use http_body_util::BodyExt;

        struct Stalled;
        impl Body for Stalled {
            type Data = Bytes;
            type Error = tonic::Status;
            fn poll_frame(
                self: Pin<&mut Self>,
                _cx: &mut Context<'_>,
            ) -> Poll<Option<Result<Frame<Bytes>, tonic::Status>>> {
                Poll::Pending
            }
        }

        let body = DeadlineBody::new(tonic::body::boxed(Stalled), Duration::from_millis(20));
        let err = body.collect().await.expect_err("stalled body should fail");
        assert_eq!(err.code(), tonic::Code::DeadlineExceeded);
    }

    #[tokio::test]
    async fn request_body_that_arrives_in_time_is_read() {
        use http_body_util::{BodyExt, Full};

        let inner = tonic::body::boxed(Full::new(Bytes::from_static(b"hello")));
        let body = DeadlineBody::new(inner, Duration::from_secs(5));
        let bytes = body.collect().await.unwrap().to_bytes();
        assert_eq!(bytes, Bytes::from_static(b"hello"));
    }
}
