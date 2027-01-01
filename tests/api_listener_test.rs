//! Connection handling for the public gRPC and HTTP listeners.

use serial_test::serial;
use snapchain::network::api_listener::{ApiListener, Config, TrackRequests};
use std::net::SocketAddr;
use std::time::{Duration, Instant};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};

fn config(max_connections: usize, max_connections_per_ip: usize, idle_timeout_secs: u64) -> Config {
    Config {
        max_connections,
        max_connections_per_ip,
        // Test clients connect over loopback, which is otherwise exempt from the per-IP limit.
        exempt_loopback_from_ip_limit: false,
        idle_timeout_secs,
        request_body_timeout_secs: 30,
    }
}

/// Line protocol: `PING` answers `PONG` inside a request. `HOLD` starts a request that
/// stays in flight until the connection closes, like a streaming response.
async fn start(config: Config) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let mut listener = ApiListener::new(listener, &config, "test", None);
    tokio::spawn(async move {
        loop {
            let stream = listener.accept().await;
            tokio::spawn(async move {
                let mut held = Vec::new();
                let mut buf = String::new();
                let mut reader = BufReader::new(stream);
                loop {
                    buf.clear();
                    match reader.read_line(&mut buf).await {
                        Ok(0) | Err(_) => break,
                        Ok(_) => {}
                    }
                    match buf.trim() {
                        "PING" => {
                            let _request = reader.get_ref().begin_request();
                            if reader.get_mut().write_all(b"PONG\n").await.is_err() {
                                break;
                            }
                        }
                        "HOLD" => held.push(reader.get_ref().begin_request()),
                        _ => {}
                    }
                }
                drop(held);
            });
        }
    });
    addr
}

struct Client {
    lines: tokio::io::Lines<BufReader<tokio::net::tcp::OwnedReadHalf>>,
    write: tokio::net::tcp::OwnedWriteHalf,
}

impl Client {
    async fn connect(addr: SocketAddr) -> Client {
        let (read, write) = TcpStream::connect(addr).await.unwrap().into_split();
        Client {
            lines: BufReader::new(read).lines(),
            write,
        }
    }

    async fn send(&mut self, line: &str) {
        let _ = self.write.write_all(format!("{line}\n").as_bytes()).await;
    }

    async fn ping(&mut self) -> bool {
        self.send("PING").await;
        matches!(
            tokio::time::timeout(Duration::from_secs(5), self.lines.next_line()).await,
            Ok(Ok(Some(line))) if line == "PONG"
        )
    }

    /// Waits for the server to close the connection, skipping anything it sends first
    /// (such as an HTTP/2 server preface).
    async fn closed_within(&mut self, wait: Duration) -> bool {
        let reader = self.lines.get_mut();
        tokio::time::timeout(wait, async {
            let mut buf = [0u8; 1024];
            loop {
                match reader.read(&mut buf).await {
                    Ok(0) | Err(_) => return,
                    Ok(_) => {}
                }
            }
        })
        .await
        .is_ok()
    }
}

fn open_fds() -> u64 {
    std::fs::read_dir("/dev/fd").unwrap().count() as u64
}

/// Lowers RLIMIT_NOFILE for the test and restores it on drop.
struct FdLimit {
    soft: u64,
    hard: u64,
}

impl FdLimit {
    fn lower_to(limit: u64) -> FdLimit {
        use nix::sys::resource::{getrlimit, setrlimit, Resource};
        let (soft, hard) = getrlimit(Resource::RLIMIT_NOFILE).unwrap();
        setrlimit(Resource::RLIMIT_NOFILE, limit, hard).unwrap();
        FdLimit { soft, hard }
    }
}

impl Drop for FdLimit {
    fn drop(&mut self) {
        use nix::sys::resource::{setrlimit, Resource};
        let _ = setrlimit(Resource::RLIMIT_NOFILE, self.soft, self.hard);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn keeps_accepting_after_running_out_of_file_descriptors() {
    let addr = start(config(100_000, 100_000, 300)).await;
    let mut busy = Client::connect(addr).await;
    busy.send("HOLD").await;
    assert!(busy.ping().await);

    let limit = FdLimit::lower_to(open_fds() + 64);
    let flood = tokio::task::spawn_blocking(move || {
        let mut held = Vec::new();
        let mut failures = 0;
        while held.len() < 1_000 && failures < 32 {
            match std::net::TcpStream::connect(addr) {
                Ok(s) => held.push(s),
                Err(_) => failures += 1,
            }
        }
        held
    })
    .await
    .unwrap();
    assert!(flood.len() < 1_000, "the fd limit was never reached");

    // Give the server time to hit EMFILE on the queued connections.
    tokio::time::sleep(Duration::from_millis(500)).await;
    drop(flood);
    drop(limit);
    tokio::time::sleep(Duration::from_millis(500)).await;

    let mut after = Client::connect(addr).await;
    assert!(
        after.ping().await,
        "the listener stopped accepting after running out of file descriptors"
    );
    assert!(
        busy.ping().await,
        "a connection with a request in flight was closed under fd pressure"
    );
}

#[tokio::test]
#[serial]
async fn closes_connections_idle_past_the_timeout() {
    let addr = start(config(100, 100, 1)).await;
    let mut idle = Client::connect(addr).await;
    let mut busy = Client::connect(addr).await;
    busy.send("HOLD").await;
    let mut active = Client::connect(addr).await;

    let started = Instant::now();
    while started.elapsed() < Duration::from_millis(2_500) {
        assert!(active.ping().await, "an active connection was closed");
        tokio::time::sleep(Duration::from_millis(300)).await;
    }

    assert!(
        idle.closed_within(Duration::from_secs(3)).await,
        "an idle connection was not closed"
    );
    assert!(
        busy.ping().await,
        "a connection with a request in flight was closed"
    );
}

#[tokio::test]
#[serial]
async fn evicts_the_least_recently_used_idle_connection_at_the_limit() {
    let addr = start(config(3, 100, 300)).await;
    let mut oldest = Client::connect(addr).await;
    assert!(oldest.ping().await);
    let mut middle = Client::connect(addr).await;
    assert!(middle.ping().await);
    let mut newest = Client::connect(addr).await;
    assert!(newest.ping().await);

    let mut incoming = Client::connect(addr).await;
    assert!(incoming.ping().await, "the new connection was not admitted");
    assert!(
        oldest.closed_within(Duration::from_secs(3)).await,
        "the least recently used connection was not evicted"
    );
    assert!(middle.ping().await);
    assert!(newest.ping().await);
}

#[tokio::test]
#[serial]
async fn refuses_new_connections_when_every_connection_is_busy() {
    let addr = start(config(2, 100, 300)).await;
    let mut first = Client::connect(addr).await;
    first.send("HOLD").await;
    let mut second = Client::connect(addr).await;
    second.send("HOLD").await;
    assert!(first.ping().await);
    assert!(second.ping().await);

    let mut refused = Client::connect(addr).await;
    assert!(
        refused.closed_within(Duration::from_secs(3)).await,
        "a connection over the limit was admitted"
    );
    assert!(first.ping().await);
    assert!(second.ping().await);
}

#[tokio::test]
#[serial]
async fn caps_connections_per_ip() {
    let addr = start(config(100, 2, 300)).await;
    let mut first = Client::connect(addr).await;
    assert!(first.ping().await);
    let mut second = Client::connect(addr).await;
    assert!(second.ping().await);

    let mut third = Client::connect(addr).await;
    assert!(third.ping().await);
    assert!(
        first.closed_within(Duration::from_secs(3)).await,
        "the per-IP limit did not evict the oldest idle connection"
    );
    assert!(second.ping().await);
}

/// gRPC method `/test.Slow/Call`: answers right away with headers, then sends its empty
/// response message after `delay`, like a streaming response.
#[derive(Clone)]
struct SlowResponse {
    delay: Duration,
}

impl tonic::server::NamedService for SlowResponse {
    const NAME: &'static str = "test.Slow";
}

impl tower::Service<tonic::codegen::http::Request<tonic::body::BoxBody>> for SlowResponse {
    type Response = tonic::codegen::http::Response<tonic::body::BoxBody>;
    type Error = std::convert::Infallible;
    type Future = std::future::Ready<Result<Self::Response, Self::Error>>;

    fn poll_ready(
        &mut self,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), Self::Error>> {
        std::task::Poll::Ready(Ok(()))
    }

    fn call(&mut self, _req: tonic::codegen::http::Request<tonic::body::BoxBody>) -> Self::Future {
        use futures::StreamExt;
        use hyper::body::Frame;

        let delay = self.delay;
        let message = futures::stream::once(async move {
            tokio::time::sleep(delay).await;
            Ok::<_, tonic::Status>(Frame::data(bytes::Bytes::from_static(&[0, 0, 0, 0, 0])))
        });
        let mut trailers = tonic::codegen::http::HeaderMap::new();
        trailers.insert("grpc-status", "0".parse().unwrap());
        let trailers = futures::stream::once(async move { Ok(Frame::trailers(trailers)) });
        let body = http_body_util::StreamBody::new(message.chain(trailers));
        let response = tonic::codegen::http::Response::builder()
            .header("content-type", "application/grpc")
            .body(tonic::body::boxed(body))
            .unwrap();
        std::future::ready(Ok(response))
    }
}

async fn start_grpc(config: Config, delay: Duration) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let listener = ApiListener::new(listener, &config, "test", None);
    tokio::spawn(async move {
        let result = tonic::transport::Server::builder()
            .add_service(TrackRequests::new(
                SlowResponse { delay },
                config.request_body_timeout(),
            ))
            .serve_with_incoming(listener.into_incoming())
            .await;
        eprintln!("grpc server stopped: {result:?}");
    });
    addr
}

async fn grpc_call(addr: SocketAddr) -> Result<(), tonic::Status> {
    let channel = tonic::transport::Channel::from_shared(format!("http://{addr}"))
        .unwrap()
        .connect()
        .await
        .map_err(|e| tonic::Status::unavailable(e.to_string()))?;
    let mut grpc = tonic::client::Grpc::new(channel);
    grpc.ready()
        .await
        .map_err(|e| tonic::Status::unavailable(e.to_string()))?;
    grpc.unary::<(), (), _>(
        tonic::Request::new(()),
        tonic::codegen::http::uri::PathAndQuery::from_static("/test.Slow/Call"),
        tonic::codec::ProstCodec::default(),
    )
    .await
    .map(|_| ())
}

#[tokio::test]
#[serial]
async fn grpc_response_in_progress_keeps_its_connection_open() {
    let addr = start_grpc(config(100, 100, 1), Duration::from_secs(3)).await;
    let started = Instant::now();
    grpc_call(addr)
        .await
        .expect("the connection was closed while the response was in progress");
    assert!(started.elapsed() >= Duration::from_secs(3));
}

#[tokio::test]
#[serial]
async fn grpc_closes_idle_connections() {
    let addr = start_grpc(config(100, 100, 1), Duration::ZERO).await;
    grpc_call(addr).await.unwrap();

    let mut idle = Client::connect(addr).await;
    assert!(
        idle.closed_within(Duration::from_secs(3)).await,
        "an idle gRPC connection was not closed"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn grpc_keeps_serving_after_running_out_of_file_descriptors() {
    let addr = start_grpc(config(100_000, 100_000, 300), Duration::ZERO).await;
    grpc_call(addr).await.unwrap();

    let limit = FdLimit::lower_to(open_fds() + 64);
    let flood = tokio::task::spawn_blocking(move || {
        let mut held = Vec::new();
        let mut failures = 0;
        while held.len() < 1_000 && failures < 32 {
            match std::net::TcpStream::connect(addr) {
                Ok(s) => held.push(s),
                Err(_) => failures += 1,
            }
        }
        held
    })
    .await
    .unwrap();
    assert!(flood.len() < 1_000, "the fd limit was never reached");

    tokio::time::sleep(Duration::from_millis(500)).await;
    drop(flood);
    drop(limit);
    tokio::time::sleep(Duration::from_millis(500)).await;

    grpc_call(addr)
        .await
        .expect("the gRPC server stopped after running out of file descriptors");
}
