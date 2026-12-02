use alloy_consensus::BlockHeader;
use alloy_json_rpc::{RequestPacket, ResponsePacket};
use alloy_network::{Ethereum, Network};
use alloy_primitives::U64;
use alloy_provider::{Provider, ProviderBuilder, ProviderLayer};
use alloy_reorg_monitor::{ChainEvent, EventReceiver, HeaderHash, ReorgLayer, ReorgProvider};
use alloy_rpc_client::ClientBuilder;
use alloy_transport::{TransportError, TransportFut};
use std::{
    io::{BufRead, BufReader},
    process::{Child, Command, Stdio},
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::time::timeout;

const POLL: Duration = Duration::from_millis(100);

type MethodLog = Arc<Mutex<Vec<String>>>;

#[derive(Clone)]
struct RecordLayer {
    methods: MethodLog,
}

#[derive(Clone)]
struct RecordService<S> {
    inner: S,
    methods: MethodLog,
}

impl<S> tower::Layer<S> for RecordLayer {
    type Service = RecordService<S>;

    fn layer(&self, inner: S) -> Self::Service {
        RecordService {
            inner,
            methods: Arc::clone(&self.methods),
        }
    }
}

impl<S> tower::Service<RequestPacket> for RecordService<S>
where
    S: tower::Service<RequestPacket, Response = ResponsePacket, Error = TransportError>
        + Send
        + Sync
        + 'static,
    S::Future: Send,
{
    type Response = ResponsePacket;
    type Error = TransportError;
    type Future = TransportFut<'static>;

    fn poll_ready(
        &mut self,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, req: RequestPacket) -> Self::Future {
        for name in req.method_names() {
            self.methods.lock().unwrap().push(name.to_owned());
        }
        Box::pin(self.inner.call(req))
    }
}

struct Anvil {
    child: Child,
    port: u16,
}

impl Drop for Anvil {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn anvil_available() -> bool {
    match Command::new("anvil")
        .arg("--version")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
    {
        Ok(status) if status.success() => true,
        _ => {
            eprintln!("anvil --version failed; skipping anvil feed tests");
            false
        }
    }
}

fn spawn_anvil() -> Anvil {
    spawn_anvil_on(0)
}

fn spawn_anvil_on(requested: u16) -> Anvil {
    let mut child = Command::new("anvil")
        .args(["--host", "127.0.0.1", "--port", &requested.to_string()])
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn anvil");
    let stdout = child.stdout.take().expect("anvil stdout");
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        for line in BufReader::new(stdout).lines() {
            let Ok(line) = line else { break };
            let Some(rest) = line.strip_prefix("Listening on 127.0.0.1:") else {
                continue;
            };
            if let Ok(port) = rest.trim().parse::<u16>() {
                let _ = tx.send(port);
            }
        }
    });
    let port = rx
        .recv_timeout(Duration::from_secs(10))
        .unwrap_or_else(|_| panic!("anvil did not listen on {requested}"));
    assert!(
        requested == 0 || port == requested,
        "anvil listened on {port}, requested {requested}"
    );
    Anvil { child, port }
}

fn url(scheme: &str, port: u16) -> String {
    format!("{scheme}://127.0.0.1:{port}")
}

#[cfg(feature = "ws")]
fn free_port() -> u16 {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind a free port");
    listener.local_addr().expect("local addr").port()
}

macro_rules! connect {
    ($url:expr) => {{
        let methods = Arc::new(Mutex::new(Vec::new()));
        let client = ClientBuilder::default()
            .layer(RecordLayer {
                methods: Arc::clone(&methods),
            })
            .connect($url)
            .await
            .expect("connect");
        let provider = ReorgLayer::new()
            .poll_interval(POLL)
            .layer(ProviderBuilder::new().connect_client(client));
        (provider, methods)
    }};
}

async fn mine(provider: &impl Provider<Ethereum>, blocks: u64) {
    provider
        .raw_request::<_, ()>("anvil_mine".into(), (Some(U64::from(blocks)), None::<U64>))
        .await
        .expect("anvil_mine");
}

async fn mine_unrecorded(url: &str, blocks: u64) {
    let provider = ProviderBuilder::new()
        .connect(url)
        .await
        .expect("connect miner");
    mine(&provider, blocks).await;
}

fn recorded(methods: &MethodLog) -> Vec<String> {
    methods.lock().unwrap().clone()
}

fn has_method(methods: &[String], name: &str) -> bool {
    methods.iter().any(|method| method == name)
}

async fn wait_for_method(methods: &MethodLog, name: &str) {
    timeout(Duration::from_secs(5), async {
        loop {
            if has_method(&recorded(methods), name) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for {name}"));
}

async fn new_block_numbers(events: &mut EventReceiver, count: usize) -> Vec<u64> {
    let mut numbers = Vec::new();
    timeout(Duration::from_secs(5), async {
        while numbers.len() < count {
            if let ChainEvent::NewBlock { number, .. } = events.recv().await.expect("event channel")
            {
                numbers.push(number);
            }
        }
    })
    .await
    .expect("timed out waiting for NewBlock");
    numbers
}

async fn assert_new_block<P>(
    provider: ReorgProvider<P, Ethereum>,
    methods: MethodLog,
    subscription: bool,
) where
    P: Provider<Ethereum> + Clone + Send + 'static,
    <Ethereum as Network>::HeaderResponse: BlockHeader + HeaderHash + Clone + Send + Sync,
{
    let mut events = provider.spawn_reorg_monitor();
    let ready = if subscription {
        "eth_subscribe"
    } else {
        "eth_newBlockFilter"
    };
    wait_for_method(&methods, ready).await;
    mine(&provider, 1).await;
    let numbers = new_block_numbers(&mut events, 1).await;
    assert_eq!(numbers, vec![1]);
    let seen = recorded(&methods);
    if subscription {
        assert!(has_method(&seen, "eth_subscribe"), "{seen:?}");
        assert!(!has_method(&seen, "eth_newBlockFilter"), "{seen:?}");
    } else {
        assert!(has_method(&seen, "eth_newBlockFilter"), "{seen:?}");
        assert!(!has_method(&seen, "eth_subscribe"), "{seen:?}");
    }
}

async fn assert_gap_fill<P>(
    provider: ReorgProvider<P, Ethereum>,
    methods: MethodLog,
    subscription: bool,
) where
    P: Provider<Ethereum> + Clone + Send + 'static,
    <Ethereum as Network>::HeaderResponse: BlockHeader + HeaderHash + Clone + Send + Sync,
{
    mine(&provider, 3).await;
    let mut events = provider.spawn_reorg_monitor();
    let ready = if subscription {
        "eth_subscribe"
    } else {
        "eth_newBlockFilter"
    };
    wait_for_method(&methods, ready).await;
    mine(&provider, 1).await;
    let numbers = new_block_numbers(&mut events, 4).await;
    for number in [1, 2, 3, 4] {
        assert!(numbers.contains(&number), "{numbers:?}");
    }
    let seen = recorded(&methods);
    assert!(
        has_method(&seen, "eth_getBlockByHash"),
        "missing parents were not fetched: {seen:?}"
    );
}

async fn assert_shutdown<P>(
    url: &str,
    provider: ReorgProvider<P, Ethereum>,
    methods: MethodLog,
    subscription: bool,
) where
    P: Provider<Ethereum> + Clone + Send + 'static,
    <Ethereum as Network>::HeaderResponse: BlockHeader + HeaderHash + Clone + Send + Sync,
{
    let mut events = provider.spawn_reorg_monitor();
    let ready = if subscription {
        "eth_subscribe"
    } else {
        "eth_newBlockFilter"
    };
    wait_for_method(&methods, ready).await;
    mine(&provider, 1).await;
    let numbers = new_block_numbers(&mut events, 1).await;
    assert_eq!(numbers, vec![1]);

    provider.shutdown();
    tokio::time::sleep(Duration::from_millis(300)).await;
    let snapshot = recorded(&methods);
    while events.try_recv().is_ok() {}

    mine_unrecorded(url, 2).await;
    tokio::time::sleep(POLL * 3).await;
    assert_eq!(recorded(&methods), snapshot);
    assert!(events.try_recv().is_err());
    if subscription {
        assert!(!has_method(&snapshot, "eth_newBlockFilter"), "{snapshot:?}");
    }
}

#[tokio::test]
async fn http_poll_emits_a_new_block_without_eth_subscribe() {
    if !anvil_available() {
        return;
    }
    let anvil = spawn_anvil();
    let (provider, methods) = connect!(&url("http", anvil.port));
    assert_new_block(provider, methods, false).await;
}

#[tokio::test]
async fn http_gap_fill_includes_blocks_mined_before_spawn() {
    if !anvil_available() {
        return;
    }
    let anvil = spawn_anvil();
    let (provider, methods) = connect!(&url("http", anvil.port));
    assert_gap_fill(provider, methods, false).await;
}

#[tokio::test]
async fn http_shutdown_stops_polling() {
    if !anvil_available() {
        return;
    }
    let anvil = spawn_anvil();
    let endpoint = url("http", anvil.port);
    let (provider, methods) = connect!(&endpoint);
    assert_shutdown(&endpoint, provider, methods, false).await;
}

#[cfg(feature = "ws")]
#[tokio::test]
async fn ws_subscribe_emits_a_new_block_without_a_filter() {
    if !anvil_available() {
        return;
    }
    let anvil = spawn_anvil();
    let (provider, methods) = connect!(&url("ws", anvil.port));
    assert_new_block(provider, methods, true).await;
}

#[cfg(feature = "ws")]
#[tokio::test]
async fn ws_gap_fill_includes_blocks_mined_before_spawn() {
    if !anvil_available() {
        return;
    }
    let anvil = spawn_anvil();
    let (provider, methods) = connect!(&url("ws", anvil.port));
    assert_gap_fill(provider, methods, true).await;
}

#[cfg(feature = "ws")]
#[tokio::test]
async fn ws_shutdown_does_not_poll() {
    if !anvil_available() {
        return;
    }
    let anvil = spawn_anvil();
    let endpoint = url("ws", anvil.port);
    let (provider, methods) = connect!(&endpoint);
    assert_shutdown(&endpoint, provider, methods, true).await;
}

#[cfg(feature = "ws")]
async fn connect_ws(
    port: u16,
    max_retries: u32,
    retry_interval: Duration,
) -> (
    ReorgProvider<impl Provider<Ethereum> + Clone + 'static, Ethereum>,
    MethodLog,
) {
    let methods = Arc::new(Mutex::new(Vec::new()));
    let ws = alloy_provider::WsConnect::new(url("ws", port))
        .with_max_retries(max_retries)
        .with_retry_interval(retry_interval)
        .with_keepalive_interval(Duration::from_millis(200));
    let client = ClientBuilder::default()
        .layer(RecordLayer {
            methods: Arc::clone(&methods),
        })
        .ws(ws)
        .await
        .expect("connect");
    let provider = ReorgLayer::new()
        .poll_interval(POLL)
        .layer(ProviderBuilder::new().connect_client(client));
    (provider, methods)
}

#[cfg(feature = "ws")]
async fn next_event(events: &mut EventReceiver) -> ChainEvent {
    timeout(Duration::from_secs(8), events.recv())
        .await
        .expect("timed out waiting for an event")
        .expect("event channel")
}

#[cfg(feature = "ws")]
#[tokio::test]
async fn ws_subscription_resumes_after_anvil_restarts_on_the_same_port() {
    if !anvil_available() {
        return;
    }
    let port = free_port();
    let anvil = spawn_anvil_on(port);
    let (provider, methods) = connect_ws(port, 30, Duration::from_millis(50)).await;
    let mut events = provider.spawn_reorg_monitor();
    wait_for_method(&methods, "eth_subscribe").await;
    mine(&provider, 1).await;
    let numbers = new_block_numbers(&mut events, 1).await;
    assert_eq!(numbers, vec![1]);

    drop(anvil);
    let _anvil = spawn_anvil_on(port);
    let event = timeout(Duration::from_secs(8), async {
        loop {
            mine_unrecorded(&url("http", port), 1).await;
            tokio::select! {
                event = events.recv() => {
                    return event.expect("event channel");
                }
                _ = tokio::time::sleep(Duration::from_millis(200)) => {}
            }
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "timed out waiting for a block after restart, methods: {:?}",
            recorded(&methods)
        )
    });
    assert!(
        !matches!(event, ChainEvent::FeedEnded),
        "subscription ended instead of resuming: {event:?}, methods: {:?}",
        recorded(&methods)
    );
    let seen = recorded(&methods);
    assert!(
        !has_method(&seen, "eth_newBlockFilter"),
        "resumed feed polled: {seen:?}"
    );
}

#[cfg(feature = "ws")]
#[tokio::test]
async fn ws_dead_socket_emits_feed_ended_and_does_not_poll() {
    if !anvil_available() {
        return;
    }
    let port = free_port();
    let anvil = spawn_anvil_on(port);
    let (provider, methods) = connect_ws(port, 1, Duration::from_millis(50)).await;
    let mut events = provider.spawn_reorg_monitor();
    wait_for_method(&methods, "eth_subscribe").await;
    mine(&provider, 1).await;
    let numbers = new_block_numbers(&mut events, 1).await;
    assert_eq!(numbers, vec![1]);

    drop(anvil);
    let event = next_event(&mut events).await;
    assert!(
        matches!(event, ChainEvent::FeedEnded),
        "expected FeedEnded, got {event:?}"
    );
    let snapshot = recorded(&methods);
    assert!(
        !has_method(&snapshot, "eth_newBlockFilter"),
        "dead client was polled: {snapshot:?}"
    );
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert_eq!(recorded(&methods), snapshot);
    assert!(events.try_recv().is_err());
}
