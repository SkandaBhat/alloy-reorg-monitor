use alloy_consensus::BlockHeader;
use alloy_json_rpc::{RequestPacket, ResponsePacket};
use alloy_network::{Ethereum, Network, TransactionBuilder};
use alloy_primitives::{B256, U256, U64};
use alloy_provider::{Provider, ProviderBuilder, ProviderLayer, RootProvider};
use alloy_reorg_monitor::{
    ChainEvent, DetectorStopped, EventReceiver, HeaderHash, ReorgExt, ReorgLayer, ReorgProvider,
};
use alloy_rpc_client::ClientBuilder;
use alloy_rpc_types::TransactionRequest;
use alloy_transport::{TransportError, TransportFut};
use std::{
    io::{BufRead, BufReader},
    process::{Child, Command, Stdio},
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::broadcast::error::TryRecvError;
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
            if std::env::var_os("ANVIL_REQUIRED").is_some() {
                panic!("ANVIL_REQUIRED is set but `anvil --version` failed");
            }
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
    ($url:expr) => {
        connect!($url, 256)
    };
    ($url:expr, $lookback:expr) => {{
        let methods = Arc::new(Mutex::new(Vec::new()));
        let client = ClientBuilder::default()
            .layer(RecordLayer {
                methods: Arc::clone(&methods),
            })
            .connect($url)
            .await
            .expect("connect");
        let provider = ReorgLayer::new()
            .lookback($lookback)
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

fn count_method(methods: &[String], name: &str) -> usize {
    methods
        .iter()
        .filter(|method| method.as_str() == name)
        .count()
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
    let mut events = provider.spawn_reorg_monitor().expect("spawn detector");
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
    let mut events = provider.spawn_reorg_monitor().expect("spawn detector");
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
    let mut events = provider.spawn_reorg_monitor().expect("spawn detector");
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
    wait_until_closed(&mut events).await;
    let snapshot = recorded(&methods);

    mine_unrecorded(url, 2).await;
    tokio::time::sleep(POLL * 3).await;
    assert_eq!(recorded(&methods), snapshot);
    assert!(matches!(events.try_recv(), Err(TryRecvError::Closed)));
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
    let mut events = provider.spawn_reorg_monitor().expect("spawn detector");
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
    let mut events = provider.spawn_reorg_monitor().expect("spawn detector");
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

const EVENT_TIMEOUT: Duration = Duration::from_secs(8);

fn ready_method(subscription: bool) -> &'static str {
    if subscription {
        "eth_subscribe"
    } else {
        "eth_newBlockFilter"
    }
}

async fn take_events(events: &mut EventReceiver, count: usize) -> Vec<ChainEvent> {
    let mut taken = Vec::with_capacity(count);
    timeout(EVENT_TIMEOUT, async {
        while taken.len() < count {
            taken.push(events.recv().await.expect("event channel"));
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out after {} events: {taken:?}", taken.len()));
    taken
}

fn assert_no_more(events: &mut EventReceiver) {
    if let Ok(event) = events.try_recv() {
        panic!("unexpected event: {event:?}");
    }
}

fn expect_new_block(event: &ChainEvent, number: u64, hash: B256) {
    match event {
        ChainEvent::NewBlock {
            number: got_number,
            hash: got_hash,
        } => {
            assert_eq!(*got_number, number, "{event:?}");
            assert_eq!(*got_hash, hash, "{event:?}");
        }
        other => panic!("expected NewBlock {number} {hash}, got {other:?}"),
    }
}

async fn hash_at(provider: &impl Provider<Ethereum>, number: u64) -> B256 {
    provider
        .get_block_by_number(number.into())
        .await
        .expect("get block")
        .unwrap_or_else(|| panic!("missing block {number}"))
        .header
        .hash
}

async fn snapshot_id(provider: &impl Provider<Ethereum>) -> String {
    provider
        .raw_request::<_, String>("evm_snapshot".into(), ())
        .await
        .expect("evm_snapshot")
}

async fn revert_to(provider: &impl Provider<Ethereum>, id: &str) {
    let reverted: bool = provider
        .raw_request("evm_revert".into(), (id,))
        .await
        .expect("evm_revert");
    assert!(reverted, "evm_revert rejected snapshot {id}");
}

async fn control_provider(port: u16) -> impl Provider<Ethereum> {
    ProviderBuilder::new()
        .connect(&url("http", port))
        .await
        .expect("http control")
}

async fn send_value(provider: &impl Provider<Ethereum>) {
    let accounts = provider.get_accounts().await.expect("eth_accounts");
    let request = TransactionRequest::default()
        .with_from(accounts[0])
        .with_to(accounts[1])
        .with_value(U256::from(1));
    let _: B256 = provider
        .raw_request("eth_sendTransaction".into(), (request,))
        .await
        .expect("eth_sendTransaction");
}

async fn assert_one_block_reorg<P>(
    provider: ReorgProvider<P, Ethereum>,
    methods: MethodLog,
    control: &impl Provider<Ethereum>,
    subscription: bool,
) where
    P: Provider<Ethereum> + Clone + Send + 'static,
    <Ethereum as Network>::HeaderResponse: BlockHeader + HeaderHash + Clone + Send + Sync,
{
    let mut events = provider.spawn_reorg_monitor().expect("spawn detector");
    wait_for_method(&methods, ready_method(subscription)).await;

    mine(control, 1).await;
    let base = take_events(&mut events, 1).await;
    let ancestor = hash_at(control, 1).await;
    expect_new_block(&base[0], 1, ancestor);

    let snap = snapshot_id(control).await;
    mine(control, 1).await;
    let old = take_events(&mut events, 1).await;
    let old_hash = hash_at(control, 2).await;
    expect_new_block(&old[0], 2, old_hash);

    revert_to(control, &snap).await;
    send_value(control).await;
    let switched = take_events(&mut events, 1).await;
    let new_hash = hash_at(control, 2).await;
    assert_ne!(old_hash, new_hash, "replacement block reused the old hash");

    match &switched[0] {
        ChainEvent::Reorg {
            depth,
            ancestor: got_ancestor,
            old_chain,
            new_chain,
            old_tip,
            new_tip,
        } => {
            assert_eq!(*depth, 1);
            assert_eq!(*got_ancestor, ancestor);
            assert_eq!(old_chain.as_slice(), &[old_hash]);
            assert_eq!(new_chain.as_slice(), &[new_hash]);
            assert_eq!(*old_tip, old_hash);
            assert_eq!(*new_tip, new_hash);
        }
        other => panic!("expected Reorg, got {other:?}"),
    }
    assert_no_more(&mut events);
}

async fn assert_three_block_reorg<P>(
    provider: ReorgProvider<P, Ethereum>,
    methods: MethodLog,
    control: &impl Provider<Ethereum>,
    subscription: bool,
) where
    P: Provider<Ethereum> + Clone + Send + 'static,
    <Ethereum as Network>::HeaderResponse: BlockHeader + HeaderHash + Clone + Send + Sync,
{
    let mut events = provider.spawn_reorg_monitor().expect("spawn detector");
    wait_for_method(&methods, ready_method(subscription)).await;

    mine(control, 1).await;
    let base = take_events(&mut events, 1).await;
    let ancestor = hash_at(control, 1).await;
    expect_new_block(&base[0], 1, ancestor);

    let snap = snapshot_id(control).await;
    let mut old_chain = Vec::with_capacity(3);
    for number in 2..=4 {
        mine(control, 1).await;
        let mined = take_events(&mut events, 1).await;
        let hash = hash_at(control, number).await;
        expect_new_block(&mined[0], number, hash);
        old_chain.push(hash);
    }
    let old_tip = *old_chain.last().expect("three removed blocks");

    revert_to(control, &snap).await;
    send_value(control).await;
    let switched = take_events(&mut events, 1).await;
    let first_new = hash_at(control, 2).await;
    assert_ne!(first_new, old_chain[0]);
    match &switched[0] {
        ChainEvent::Reorg {
            depth,
            ancestor: got_ancestor,
            old_chain: got_old,
            new_chain,
            old_tip: got_old_tip,
            new_tip,
        } => {
            assert_eq!(*depth, old_chain.len());
            assert_eq!(*got_ancestor, ancestor);
            assert_eq!(got_old.as_slice(), old_chain.as_slice());
            assert_eq!(new_chain.as_slice(), &[first_new]);
            assert_eq!(*got_old_tip, old_tip);
            assert_eq!(*new_tip, first_new);
        }
        other => panic!("expected Reorg, got {other:?}"),
    }

    for number in 3..=5 {
        mine(control, 1).await;
        let extended = take_events(&mut events, 1).await;
        expect_new_block(&extended[0], number, hash_at(control, number).await);
    }
    assert_no_more(&mut events);
}

async fn assert_reorg_past_pruned_ancestor<P>(
    provider: ReorgProvider<P, Ethereum>,
    methods: MethodLog,
    control: &impl Provider<Ethereum>,
    subscription: bool,
    lookback: usize,
) where
    P: Provider<Ethereum> + Clone + Send + 'static,
    <Ethereum as Network>::HeaderResponse: BlockHeader + HeaderHash + Clone + Send + Sync,
{
    let snapshot_above_genesis = lookback as u64 + 1;
    let blocks_that_drop_the_snapshot = lookback as u64 + 1;
    let old_tip_height = snapshot_above_genesis + blocks_that_drop_the_snapshot;
    let new_head_height = snapshot_above_genesis + 1;

    let mut events = provider.spawn_reorg_monitor().expect("spawn detector");
    wait_for_method(&methods, ready_method(subscription)).await;

    for number in 1..=snapshot_above_genesis {
        mine(control, 1).await;
        let mined = take_events(&mut events, 1).await;
        expect_new_block(&mined[0], number, hash_at(control, number).await);
    }
    let snap = snapshot_id(control).await;

    let mut old_tip = B256::ZERO;
    let mut replaced = B256::ZERO;
    for number in new_head_height..=old_tip_height {
        mine(control, 1).await;
        let mined = take_events(&mut events, 1).await;
        let hash = hash_at(control, number).await;
        expect_new_block(&mined[0], number, hash);
        if number == new_head_height {
            replaced = hash;
        }
        old_tip = hash;
    }

    revert_to(control, &snap).await;
    send_value(control).await;
    let switched = take_events(&mut events, 1).await;
    let new_hash = hash_at(control, new_head_height).await;
    assert_ne!(
        replaced, new_hash,
        "replacement block reused the pruned hash"
    );
    match &switched[0] {
        ChainEvent::DeepReorg {
            old_tip: got_old,
            new_tip,
            number,
            lookback: got_lookback,
        } => {
            assert_eq!(*got_old, old_tip);
            assert_eq!(*new_tip, new_hash);
            assert_eq!(*number, new_head_height);
            assert_eq!(*got_lookback, lookback);
        }
        other => panic!("expected DeepReorg, got {other:?}"),
    }

    mine(control, 1).await;
    let continued = take_events(&mut events, 1).await;
    expect_new_block(
        &continued[0],
        new_head_height + 1,
        hash_at(control, new_head_height + 1).await,
    );
    assert_no_more(&mut events);
}

async fn assert_past_lookback<P>(
    provider: ReorgProvider<P, Ethereum>,
    methods: MethodLog,
    control: &impl Provider<Ethereum>,
    subscription: bool,
    lookback: usize,
) where
    P: Provider<Ethereum> + Clone + Send + 'static,
    <Ethereum as Network>::HeaderResponse: BlockHeader + HeaderHash + Clone + Send + Sync,
{
    let premined = lookback as u64 + 2;
    mine(control, premined).await;
    let genesis = hash_at(control, 0).await;

    let mut events = provider.spawn_reorg_monitor().expect("spawn detector");
    wait_for_method(&methods, ready_method(subscription)).await;
    mine(control, 1).await;

    let head_number = premined + 1;
    let head = hash_at(control, head_number).await;
    let reseeded = take_events(&mut events, 1).await;
    match &reseeded[0] {
        ChainEvent::DeepReorg {
            old_tip,
            new_tip,
            number,
            lookback: got_lookback,
        } => {
            assert_eq!(*old_tip, genesis);
            assert_eq!(*new_tip, head);
            assert_eq!(*number, head_number);
            assert_eq!(*got_lookback, lookback);
        }
        other => panic!("expected DeepReorg, got {other:?}"),
    }

    mine(control, 1).await;
    let next_number = head_number + 1;
    let continued = take_events(&mut events, 1).await;
    expect_new_block(
        &continued[0],
        next_number,
        hash_at(control, next_number).await,
    );
    assert_no_more(&mut events);
}

async fn assert_plain_mining<P>(
    provider: ReorgProvider<P, Ethereum>,
    methods: MethodLog,
    control: &impl Provider<Ethereum>,
    subscription: bool,
) where
    P: Provider<Ethereum> + Clone + Send + 'static,
    <Ethereum as Network>::HeaderResponse: BlockHeader + HeaderHash + Clone + Send + Sync,
{
    let mut events = provider.spawn_reorg_monitor().expect("spawn detector");
    wait_for_method(&methods, ready_method(subscription)).await;
    let count = 5u64;
    mine(control, count).await;
    let mined = take_events(&mut events, count as usize).await;
    for (index, event) in mined.iter().enumerate() {
        let number = index as u64 + 1;
        assert!(
            matches!(event, ChainEvent::NewBlock { .. }),
            "plain mining emitted {event:?}"
        );
        expect_new_block(event, number, hash_at(control, number).await);
    }
    assert_no_more(&mut events);
}

#[tokio::test]
async fn http_reorgs_one_block_at_the_same_height() {
    if !anvil_available() {
        return;
    }
    let anvil = spawn_anvil();
    let (provider, methods) = connect!(&url("http", anvil.port));
    let control = control_provider(anvil.port).await;
    assert_one_block_reorg(provider, methods, &control, false).await;
}

#[tokio::test]
async fn http_reorgs_three_blocks_onto_a_longer_chain() {
    if !anvil_available() {
        return;
    }
    let anvil = spawn_anvil();
    let (provider, methods) = connect!(&url("http", anvil.port));
    let control = control_provider(anvil.port).await;
    assert_three_block_reorg(provider, methods, &control, false).await;
}

#[tokio::test]
async fn http_reorg_past_pruned_ancestor_emits_deep_reorg() {
    if !anvil_available() {
        return;
    }
    let anvil = spawn_anvil();
    let lookback = 2;
    let (provider, methods) = connect!(&url("http", anvil.port), lookback);
    let control = control_provider(anvil.port).await;
    assert_reorg_past_pruned_ancestor(provider, methods, &control, false, lookback).await;
}

#[tokio::test]
async fn http_head_past_lookback_reseeds_and_continues() {
    if !anvil_available() {
        return;
    }
    let anvil = spawn_anvil();
    let (provider, methods) = connect!(&url("http", anvil.port), 2);
    let control = control_provider(anvil.port).await;
    assert_past_lookback(provider, methods, &control, false, 2).await;
}

#[tokio::test]
async fn http_plain_mining_emits_only_new_blocks() {
    if !anvil_available() {
        return;
    }
    let anvil = spawn_anvil();
    let (provider, methods) = connect!(&url("http", anvil.port));
    let control = control_provider(anvil.port).await;
    assert_plain_mining(provider, methods, &control, false).await;
}

#[cfg(feature = "ws")]
#[tokio::test]
async fn ws_reorgs_one_block_at_the_same_height() {
    if !anvil_available() {
        return;
    }
    let anvil = spawn_anvil();
    let (provider, methods) = connect!(&url("ws", anvil.port));
    let control = control_provider(anvil.port).await;
    assert_one_block_reorg(provider, methods, &control, true).await;
}

#[cfg(feature = "ws")]
#[tokio::test]
async fn ws_reorgs_three_blocks_onto_a_longer_chain() {
    if !anvil_available() {
        return;
    }
    let anvil = spawn_anvil();
    let (provider, methods) = connect!(&url("ws", anvil.port));
    let control = control_provider(anvil.port).await;
    assert_three_block_reorg(provider, methods, &control, true).await;
}

#[cfg(feature = "ws")]
#[tokio::test]
async fn ws_reorg_past_pruned_ancestor_emits_deep_reorg() {
    if !anvil_available() {
        return;
    }
    let anvil = spawn_anvil();
    let lookback = 2;
    let (provider, methods) = connect!(&url("ws", anvil.port), lookback);
    let control = control_provider(anvil.port).await;
    assert_reorg_past_pruned_ancestor(provider, methods, &control, true, lookback).await;
}

#[cfg(feature = "ws")]
#[tokio::test]
async fn ws_head_past_lookback_reseeds_and_continues() {
    if !anvil_available() {
        return;
    }
    let anvil = spawn_anvil();
    let (provider, methods) = connect!(&url("ws", anvil.port), 2);
    let control = control_provider(anvil.port).await;
    assert_past_lookback(provider, methods, &control, true, 2).await;
}

#[tokio::test]
async fn http_clones_share_one_block_filter() {
    if !anvil_available() {
        return;
    }
    let anvil = spawn_anvil();
    let (provider, methods) = connect!(&url("http", anvil.port));
    let early = provider.clone();
    let mut events = provider.spawn_reorg_monitor().expect("spawn detector");
    assert!(
        early.subscribe_reorgs().is_some(),
        "a clone made before spawn did not see the channel"
    );
    let mut early_events = early.spawn_reorg_monitor().expect("spawn detector");
    let late = provider.clone();
    let mut late_events = late.spawn_reorg_monitor().expect("spawn detector");

    wait_for_method(&methods, "eth_newBlockFilter").await;
    tokio::time::sleep(POLL * 3).await;
    let seen = recorded(&methods);
    assert_eq!(
        count_method(&seen, "eth_newBlockFilter"),
        1,
        "clones started more than one detector: {seen:?}"
    );

    mine(&provider, 1).await;
    assert_eq!(new_block_numbers(&mut events, 1).await, vec![1]);
    assert_eq!(new_block_numbers(&mut early_events, 1).await, vec![1]);
    assert_eq!(new_block_numbers(&mut late_events, 1).await, vec![1]);

    let duplicate = timeout(POLL * 3, async {
        loop {
            if let ChainEvent::NewBlock { .. } = events.recv().await.expect("event channel") {
                return;
            }
        }
    })
    .await;
    assert!(
        duplicate.is_err(),
        "one mined block produced a second NewBlock"
    );
}

#[tokio::test]
async fn http_shutdown_on_a_clone_stops_polling() {
    if !anvil_available() {
        return;
    }
    let anvil = spawn_anvil();
    let endpoint = url("http", anvil.port);
    let (provider, methods) = connect!(&endpoint);
    let clone = provider.clone();
    let mut events = provider.spawn_reorg_monitor().expect("spawn detector");
    wait_for_method(&methods, "eth_newBlockFilter").await;
    mine(&provider, 1).await;
    assert_eq!(new_block_numbers(&mut events, 1).await, vec![1]);

    clone.shutdown();
    wait_until_closed(&mut events).await;
    let snapshot = recorded(&methods);

    mine_unrecorded(&endpoint, 2).await;
    tokio::time::sleep(POLL * 3).await;
    assert_eq!(recorded(&methods), snapshot);
    assert!(matches!(events.try_recv(), Err(TryRecvError::Closed)));
    assert!(
        matches!(provider.spawn_reorg_monitor(), Err(DetectorStopped)),
        "shutdown must not leave a spawn that hangs"
    );
    assert!(provider.subscribe_reorgs().is_none());
}

#[tokio::test]
async fn http_detector_runs_until_the_last_clone_drops() {
    if !anvil_available() {
        return;
    }
    let anvil = spawn_anvil();
    let endpoint = url("http", anvil.port);
    let (provider, methods) = connect!(&endpoint);
    let kept = provider.clone();
    let mut events = provider.spawn_reorg_monitor().expect("spawn detector");
    wait_for_method(&methods, "eth_newBlockFilter").await;

    drop(provider);
    tokio::time::sleep(Duration::from_millis(300)).await;
    let before = recorded(&methods).len();
    tokio::time::sleep(POLL * 4).await;
    let after_one_drop = recorded(&methods);
    assert!(
        after_one_drop.len() > before,
        "detector stopped while a clone was still alive: {after_one_drop:?}"
    );

    mine(&kept, 1).await;
    assert_eq!(new_block_numbers(&mut events, 1).await, vec![1]);

    drop(kept);
    tokio::time::sleep(Duration::from_millis(300)).await;
    let snapshot = recorded(&methods);
    mine_unrecorded(&endpoint, 2).await;
    tokio::time::sleep(POLL * 3).await;
    assert_eq!(
        recorded(&methods),
        snapshot,
        "detector kept calling the provider after the last clone dropped"
    );
    wait_until_closed(&mut events).await;
}

#[tokio::test]
async fn http_send_transaction_fills_nonce_gas_and_chain_id() {
    if !anvil_available() {
        return;
    }
    let anvil = spawn_anvil();
    let (provider, methods) = connect!(&url("http", anvil.port));
    let accounts = provider.get_accounts().await.expect("eth_accounts");
    let request = TransactionRequest::default()
        .with_from(accounts[0])
        .with_to(accounts[1])
        .with_value(U256::from(1));
    let receipt = provider
        .send_transaction(request)
        .await
        .expect("send_transaction")
        .get_receipt()
        .await
        .expect("receipt");
    assert!(receipt.status());

    let seen = recorded(&methods);
    assert!(
        has_method(&seen, "eth_chainId"),
        "chain id filler did not run: {seen:?}"
    );
    assert!(
        has_method(&seen, "eth_getTransactionCount"),
        "nonce filler did not run: {seen:?}"
    );
    assert!(
        has_method(&seen, "eth_estimateGas"),
        "gas filler did not run: {seen:?}"
    );
    assert!(
        has_method(&seen, "eth_sendTransaction") || has_method(&seen, "eth_sendRawTransaction"),
        "transaction was not submitted: {seen:?}"
    );
}

#[cfg(feature = "ws")]
#[tokio::test]
async fn ws_plain_mining_emits_only_new_blocks() {
    if !anvil_available() {
        return;
    }
    let anvil = spawn_anvil();
    let (provider, methods) = connect!(&url("ws", anvil.port));
    let control = control_provider(anvil.port).await;
    assert_plain_mining(provider, methods, &control, true).await;
}

async fn wait_until_closed(events: &mut EventReceiver) {
    timeout(Duration::from_secs(2), async {
        loop {
            match events.try_recv() {
                Err(TryRecvError::Closed) => return,
                Ok(ChainEvent::FeedEnded) => panic!("stop emitted FeedEnded"),
                Ok(_) | Err(TryRecvError::Empty) | Err(TryRecvError::Lagged(_)) => {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            }
        }
    })
    .await
    .expect("receiver stayed open");
}

#[derive(Clone)]
struct TaskProbe<P> {
    inner: P,
    #[allow(dead_code)]
    alive: Arc<()>,
}

#[async_trait::async_trait]
impl<P, N> Provider<N> for TaskProbe<P>
where
    P: Provider<N>,
    N: Network,
{
    fn root(&self) -> &RootProvider<N> {
        self.inner.root()
    }
}

fn assert_drop_returns(drop_provider: impl FnOnce() + Send + 'static) {
    let (done_tx, done_rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(drop_provider));
        let _ = done_tx.send(result);
    });
    match done_rx.recv_timeout(Duration::from_secs(2)) {
        Ok(Ok(())) => {}
        Ok(Err(payload)) => {
            let message = payload
                .downcast_ref::<String>()
                .map(String::as_str)
                .or_else(|| payload.downcast_ref::<&str>().copied())
                .unwrap_or("non-string payload");
            panic!("drop panicked: {message}");
        }
        Err(_) => panic!("drop blocked"),
    }
}

#[tokio::test]
async fn finished_detector_does_not_restart() {
    let provider = ReorgLayer::new().layer(
        ProviderBuilder::new()
            .disable_recommended_fillers()
            .connect_mocked_client(alloy_transport::mock::Asserter::new()),
    );
    let mut events = provider.spawn_reorg_monitor().expect("spawn detector");
    timeout(Duration::from_secs(2), async {
        loop {
            if matches!(provider.spawn_reorg_monitor(), Err(DetectorStopped)) {
                return;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("a finished detector still accepted spawn");
    assert!(provider.subscribe_reorgs().is_none());
    assert!(matches!(events.try_recv(), Err(TryRecvError::Empty)));
}

#[tokio::test]
async fn http_shutdown_before_spawn_does_not_poll() {
    if !anvil_available() {
        return;
    }
    let anvil = spawn_anvil();
    let (provider, methods) = connect!(&url("http", anvil.port));
    provider.shutdown();
    assert!(matches!(
        provider.spawn_reorg_monitor(),
        Err(DetectorStopped)
    ));
    tokio::time::sleep(POLL * 3).await;
    assert_eq!(count_method(&recorded(&methods), "eth_newBlockFilter"), 0);
    assert!(provider.subscribe_reorgs().is_none());
}

#[tokio::test]
async fn http_concurrent_spawns_open_one_filter() {
    if !anvil_available() {
        return;
    }
    let anvil = spawn_anvil();
    let (provider, methods) = connect!(&url("http", anvil.port));
    let mut tasks = Vec::new();
    for _ in 0..8 {
        let provider = provider.clone();
        tasks.push(tokio::spawn(async move {
            provider.spawn_reorg_monitor().expect("spawn detector")
        }));
    }
    for task in tasks {
        task.await.expect("spawn task");
    }
    wait_for_method(&methods, "eth_newBlockFilter").await;
    tokio::time::sleep(POLL * 3).await;
    let seen = recorded(&methods);
    assert_eq!(
        count_method(&seen, "eth_newBlockFilter"),
        1,
        "concurrent spawns started more than one detector: {seen:?}"
    );
}

#[tokio::test]
async fn http_shutdown_racing_spawn_stays_stopped() {
    if !anvil_available() {
        return;
    }
    let anvil = spawn_anvil();
    let (provider, methods) = connect!(&url("http", anvil.port));
    let starter = provider.clone();
    let stopper = provider.clone();
    let spawn_task = tokio::spawn(async move {
        for _ in 0..32 {
            let _ = starter.spawn_reorg_monitor();
            tokio::task::yield_now().await;
        }
    });
    let stop_task = tokio::spawn(async move {
        for _ in 0..32 {
            stopper.shutdown();
            tokio::task::yield_now().await;
        }
    });
    spawn_task.await.expect("spawner");
    stop_task.await.expect("stopper");

    assert!(matches!(
        provider.spawn_reorg_monitor(),
        Err(DetectorStopped)
    ));
    assert!(provider.subscribe_reorgs().is_none());
    let seen = recorded(&methods);
    assert!(
        count_method(&seen, "eth_newBlockFilter") <= 1,
        "racing clones started more than one detector: {seen:?}"
    );
    tokio::time::sleep(POLL * 3).await;
    assert_eq!(
        recorded(&methods),
        seen,
        "a spawn after shutdown kept polling"
    );
}

#[test]
fn last_drop_outside_the_runtime_finishes_the_task() {
    if !anvil_available() {
        return;
    }
    let anvil = spawn_anvil();
    let endpoint = url("http", anvil.port);
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime");

    let (provider, weak, methods) = rt.block_on(async {
        let methods = Arc::new(Mutex::new(Vec::new()));
        let client = ClientBuilder::default()
            .layer(RecordLayer {
                methods: Arc::clone(&methods),
            })
            .connect(&endpoint)
            .await
            .expect("connect");
        let alive = Arc::new(());
        let weak = Arc::downgrade(&alive);
        let provider = ReorgLayer::new().poll_interval(POLL).layer(TaskProbe {
            inner: ProviderBuilder::new().connect_client(client),
            alive,
        });
        let events = provider.spawn_reorg_monitor().expect("spawn detector");
        wait_for_method(&methods, "eth_newBlockFilter").await;
        drop(events);
        (provider, weak, methods)
    });
    assert!(
        weak.strong_count() >= 2,
        "detector task did not retain the provider"
    );

    assert_drop_returns(move || drop(provider));
    rt.block_on(async {
        tokio::task::yield_now().await;
        tokio::time::sleep(Duration::from_millis(200)).await;
    });
    assert_eq!(
        weak.strong_count(),
        0,
        "detector task still holds the provider after the last drop"
    );
    assert_eq!(
        rt.metrics().num_alive_tasks(),
        0,
        "detector task is still running"
    );

    let snapshot = recorded(&methods);
    rt.block_on(async {
        mine_unrecorded(&endpoint, 1).await;
        tokio::time::sleep(POLL * 3).await;
    });
    assert_eq!(
        recorded(&methods),
        snapshot,
        "provider saw RPCs after the last clone dropped"
    );
}

#[test]
fn drop_after_the_runtime_is_gone_does_not_panic() {
    if !anvil_available() {
        return;
    }
    let anvil = spawn_anvil();
    let endpoint = url("http", anvil.port);
    let provider = {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");
        rt.block_on(async {
            let (provider, methods) = connect!(&endpoint);
            let _events = provider.spawn_reorg_monitor().expect("spawn detector");
            wait_for_method(&methods, "eth_newBlockFilter").await;
            provider
        })
    };
    assert_drop_returns(move || drop(provider));
}
