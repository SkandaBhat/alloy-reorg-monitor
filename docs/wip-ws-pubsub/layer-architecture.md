📜 Implementation Blueprint — alloy-reorgs v0.1

(July 2025 — “deferred-spawn, no-delegate” final design)

Every module path, type name and method signature is authoritative; compile errors
mean the spec was not followed.

This blueprint is not the current crate. `gap_batch` was removed. The detector fills a gap by walking parents inside `lookback` (`src/tree/gap.rs`). `examples/basic_reorg_monitor.rs` was removed. The examples are `examples/anvil_reorg_demo.rs` and `examples/watch_mainnet.rs`.

⸻

0  File-tree & naming

alloy-reorg-monitor/              # repository root
└─ alloy-reorgs/                  # crate to publish
   ├─ Cargo.toml
   ├─ src/
   │   ├─ lib.rs                  # public façade
   │   ├─ layer.rs                # ReorgLayer / ReorgProvider
   │   ├─ events.rs               # ChainEvent, aliases, ReorgExt
   │   ├─ task.rs                 # async detector + gap-fill
   │   └─ tree/
   │       ├─ mod.rs
   │       ├─ arena.rs
   │       ├─ gap.rs
   │       └─ tests.rs
   └─ examples/
       └─ basic_reorg_monitor.rs


⸻

1  Cargo.toml

[package]
name        = "alloy-reorgs"
version     = "0.1.0"
edition     = "2021"
license     = "MIT OR Apache-2.0"
repository  = "https://github.com/your-org/alloy-reorg-monitor"
categories  = ["cryptography::cryptocurrencies","network-programming"]
description = "Provider layer for real-time Ethereum fork / re-org detection (Alloy)."

[dependencies]
alloy-provider   = { version = "0.4", default-features = false }
alloy-primitives = "0.4"
tokio            = { version = "1.38", features = ["rt-multi-thread","macros"] }
futures          = "0.3"
smallvec         = "1.13"
hashbrown        = "0.14"
parking_lot      = "0.12"
once_cell        = "1.19"
delegate         = "0.10"        # only for docs tests; not used in code

[features]
serde   = ["serde/derive"]       # (de)serialize ChainEvent

There is no dependency (optional or otherwise) on alloy-multiclient;
that crate is orthogonal.

⸻

2  Public façade — src/lib.rs

//! # alloy-reorgs
//! Tower `ProviderLayer` that emits **structured fork events** for any Alloy provider.

mod layer;
mod events;

pub use layer::ReorgLayer;
pub use events::{ChainEvent, ReorgExt};


⸻

3  Events & extension trait — src/events.rs

use alloy_primitives::B256;
use tokio::sync::broadcast;

/// Streamed notifications from the detector.
#[derive(Clone, Debug)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum ChainEvent {
    NewBlock { hash: B256, number: u64 },
    Fork     { new: B256, competing: B256, number: u64 },
    Reorg    { depth: usize, old_tip: B256, new_tip: B256 },
}

pub type EventSender   = broadcast::Sender<ChainEvent>;
pub type EventReceiver = broadcast::Receiver<ChainEvent>;

/// Obtain an event stream **only after** `spawn_reorg_monitor` is called.
pub trait ReorgExt {
    fn subscribe_reorgs(&self) -> Option<EventReceiver>;
}


⸻

4  Pure fork-arena — src/tree/

4.1 arena.rs

use alloy_primitives::{Header, B256};
use hashbrown::HashMap;
use smallvec::SmallVec;
use crate::events::ChainEvent;

pub(crate) type NodeId = u32;

#[derive(Clone)]
pub(crate) struct Node {
    pub hdr: Header,
    pub parent: Option<NodeId>,
    pub children: SmallVec<[NodeId; 4]>,
}

pub(crate) struct ForkArena {
    nodes:    Vec<Node>,
    index:    HashMap<B256, NodeId>,
    best_tip: NodeId,
    lookback: usize,
}

impl ForkArena {
    pub fn new(genesis: Header, lookback: usize) -> Self { /* implement */ }

    /// Insert header; returns (event_if_any, list_of_missing_parents)
    pub fn insert(
        &mut self,
        hdr: Header,
    ) -> (Option<ChainEvent>, SmallVec<[B256; 8]>) { /* implement */ }

    /// Remove branches deeper than `best_tip.number - lookback`.
    pub fn prune(&mut self) { /* implement */ }
}

Rules:
best_tip = highest hdr.number; tie-break with lower hash.
Reorg.depth = #canonical blocks replaced.

4.2 gap.rs

Any helper fns you need for parent-hash gap detection.

4.3 tests.rs
	•	proptest inserts ≤10 000 random headers, asserts invariants.
	•	Unit tests for depth calculation.

⸻

5  Layer & wrapper — src/layer.rs

5.1 Config struct

`gap_batch` is not a field on `ReorgLayer` anymore. Gap fill is capped by `lookback`.

#[derive(Debug, Clone)]
pub struct ReorgLayer {
    pub lookback: usize,
    pub channel_capacity: usize,
    pub gap_batch: usize,
}
impl ReorgLayer {
    pub fn new() -> Self {
        Self { lookback: 256, channel_capacity: 64, gap_batch: 8 }
    }
}

5.2 Wrapper structs

use crate::events::*;
use once_cell::sync::OnceCell;

#[derive(Clone)]
struct ReorgCfg { lookback: usize, channel_capacity: usize, gap_batch: usize }

pub struct ReorgProvider<P, N: alloy_provider::Network> {
    inner:    P,
    cfg:      ReorgCfg,
    event_tx: OnceCell<EventSender>,
    handle:   OnceCell<tokio::task::JoinHandle<()>>,
    _pd:      core::marker::PhantomData<N>,
}

5.3 ProviderLayer implementation

use alloy_provider::{Provider, ProviderLayer};

impl<P, N> ProviderLayer<P, N> for ReorgLayer
where
    P: Provider<N> + Clone + Send + 'static,
    N: alloy_provider::Network + Send + Sync + 'static,
{
    type Provider = ReorgProvider<P, N>;

    fn layer(&self, inner: P) -> Self::Provider {
        ReorgProvider {
            inner,
            cfg: ReorgCfg {
                lookback: self.lookback,
                channel_capacity: self.channel_capacity,
                gap_batch: self.gap_batch,
            },
            event_tx: OnceCell::new(),
            handle:   OnceCell::new(),
            _pd: core::marker::PhantomData,
        }
    }
}

5.4 Control API

impl<P, N> ReorgProvider<P, N>
where
    P: Provider<N> + Clone + Send + 'static,
    N: alloy_provider::Network + Send + Sync + 'static,
{
    /// Spawn detector exactly once; subsequent calls just clone a receiver.
    pub fn spawn_reorg_monitor(&self) -> EventReceiver {
        let tx = self.event_tx.get_or_init(|| {
            let (tx, _) = tokio::sync::broadcast::channel(self.cfg.channel_capacity);
            tx
        });

        self.handle.get_or_init(|| {
            let prov = self.inner.clone();
            let cfg  = self.cfg.clone();
            let tx_c = tx.clone();
            tokio::spawn(async move {
                crate::task::run_detector(prov, tx_c, cfg.lookback, cfg.gap_batch).await;
            })
        });

        tx.subscribe()
    }
}

5.5 Extension trait

impl<P, N> ReorgExt for ReorgProvider<P, N>
where
    P: Provider<N>,
    N: alloy_provider::Network,
{
    fn subscribe_reorgs(&self) -> Option<EventReceiver> {
        self.event_tx.get().map(|tx| tx.subscribe())
    }
}

5.6 Minimal Provider<N> impl

(only root + watch_blocks)

#[cfg_attr(target_family = "wasm", async_trait::async_trait(?Send))]
#[cfg_attr(not(target_family = "wasm"), async_trait::async_trait)]
impl<P, N> Provider<N> for ReorgProvider<P, N>
where
    P: Provider<N>,
    N: alloy_provider::Network,
{
    type Error = P::Error;

    #[inline(always)]
    fn root(&self) -> &alloy_provider::RootProvider<N> {
        self.inner.root()
    }

    fn watch_blocks(&self) -> Result<alloy_provider::WatchStream, Self::Error> {
        self.inner.watch_blocks()
    }

    /* All other trait methods inherit their default impls
       (which forward to self.root()), so no additional code needed. */
}


⸻

6  Detector task — src/task.rs

use crate::{events::*, tree::ForkArena};
use alloy_provider::Provider;
use futures::StreamExt;

pub async fn run_detector<P, N>(
    provider: P,
    event_tx: EventSender,
    lookback: usize,
    gap_batch: usize,
)
where
    P: Provider<N> + Clone + Send + 'static,
    N: alloy_provider::Network + Send + Sync + 'static,
{
    let genesis = provider.get_block_header(0u64.into()).await.unwrap().unwrap();
    let mut arena = ForkArena::new(genesis, lookback);
    let mut heads = provider.watch_blocks()?.hashes().into_stream();

    while let Some(Ok(hdr)) = heads.next().await {
        let (evt_opt, gaps) = arena.insert(hdr);
        if let Some(evt) = evt_opt { let _ = event_tx.send(evt); }

        let mut futs = futures::stream::FuturesUnordered::new();
        for hash in gaps.into_iter().take(gap_batch) {
            let p = provider.clone();
            futs.push(async move { p.get_block_header(hash.into()).await.ok().flatten() });
        }
        while let Some(Some(parent)) = futs.next().await {
            let (evt_opt, _) = arena.insert(parent);
            if let Some(evt) = evt_opt { let _ = event_tx.send(evt); }
        }
        arena.prune();
    }
}

⸻

7  Examples

7.1 examples/basic_reorg_monitor.rs

Removed. See `examples/anvil_reorg_demo.rs` and `examples/watch_mainnet.rs`.

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let rpc = std::env::args().nth(1).expect("usage: <bin> <RPC_URL>");

    let provider = alloy::providers::ProviderBuilder::new()
        .layer(alloy_reorgs::ReorgLayer::new())
        .connect(rpc)
        .await?;

    let mut ev = provider.spawn_reorg_monitor();
    while let Ok(e) = ev.recv().await {
        println!("{e:?}");
    }
    Ok(())
}

7.2 examples/multiclient_monitor.rs

Same, but insert

.layer(
    alloy_multiclient::MultiFeedLayer::default()
        .push(url1)
        .push(url2),
)

⸻

8  Testing & CI
	•	tree/tests.rs – proptest 1 000 000 cases in < 5 s on CI VM.
	•	async unit – mocked watch_blocks() stream triggers depth-3 re-org.
	•	integration – GH Actions job: two anvil nodes (one forks at block 5);
must emit a Reorg{depth ≥ 1} within 3 s.
	•	Static: cargo fmt, clippy -D warnings, cargo deny, cargo udeps.
	•	Matrix: Rust stable & beta on ubuntu-latest.

⸻

9  Reference code for guidance
	•	Flashbots reorg monitor (arena algorithm)
https://github.com/flashbots/reorg-monitor
	•	Alloy Call-Batch layer (same minimal-override pattern)
https://github.com/alloy-rs/alloy/blob/master/crates/providers/src/layers/call_batch.rs

⸻

Deliverables
	•	cargo test --all-features green.
	•	Examples runnable out-of-the-box.
	•	Crate published to crates.io under name alloy-reorgs.