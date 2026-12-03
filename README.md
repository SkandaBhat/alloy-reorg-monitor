# Alloy Reorg Monitor

[![CI](https://github.com/SkandaBhat/alloy-reorg-monitor/actions/workflows/ci.yml/badge.svg)](https://github.com/SkandaBhat/alloy-reorg-monitor/actions/workflows/ci.yml)
[![Crates.io](https://img.shields.io/crates/v/alloy-reorg-monitor.svg)](https://crates.io/crates/alloy-reorg-monitor)
[![Documentation](https://docs.rs/alloy-reorg-monitor/badge.svg)](https://docs.rs/alloy-reorg-monitor)
[![MIT licensed](https://img.shields.io/badge/license-MIT-blue.svg)](https://github.com/SkandaBhat/alloy-reorg-monitor/blob/main/LICENSE-MIT)
[![Apache licensed](https://img.shields.io/badge/license-Apache-blue.svg)](https://github.com/SkandaBhat/alloy-reorg-monitor/blob/main/LICENSE-APACHE)
[![MSRV](https://img.shields.io/badge/MSRV-1.94.1-blue.svg)](https://github.com/SkandaBhat/alloy-reorg-monitor/blob/main/README.md#versions)

`alloy-reorg-monitor` is an Alloy `ProviderLayer` that follows a provider's head and emits [`ChainEvent`] values.

The fork tree is private. Apply [`ReorgLayer`] with `layer`, call [`ReorgProvider::spawn_reorg_monitor`], and read the [`EventReceiver`]. The provider still serves RPC calls.

The provider head is the canonical tip. That includes a head shorter than the previous tip, and a head at the same height. A header that is not a reported head moves the tip only when it extends the tip, or when its number is higher. At equal height, the first header that reached that height stays the tip until the provider reports the other header as its head.

## Install

The minimum supported Rust version is 1.94.1.

```toml
[dependencies]
alloy-reorg-monitor = "0.1"
alloy-provider = "2.7"
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

The default feature is `ws`. It builds the `subscribe_blocks` path. `default-features = false` compiles that path out, and the detector polls with `watch_blocks`.

The `serde` feature adds `Serialize` and `Deserialize` for [`ChainEvent`].

`alloy-provider` needs its default features for an HTTP `connect` string. A WebSocket URL also needs the `ws` feature on your `alloy-provider` dependency.

## Quick start

Clones of a [`ReorgProvider`] share one detector. The first [`ReorgProvider::spawn_reorg_monitor`] starts it. A later call on any clone returns another receiver for that detector. [`ReorgProvider::shutdown`] on any clone stops it for the rest of this provider's life, including a shutdown that runs before the first spawn. A later spawn returns [`Err`] with [`DetectorStopped`] and does not start another detector. The same error is returned when the task has already finished. Apply `ReorgLayer::layer` again when you want a new detector. Dropping one clone leaves the detector running. Dropping the last clone stops it. Keep one clone alive for as long as you want events.

`ProviderBuilder::new()` installs the recommended fillers. `ProviderBuilder::layer` places those fillers outside this layer, so `connect` returns a value without `spawn_reorg_monitor`. Apply `ReorgLayer::layer` after `connect`. `send_transaction`, `call`, and `estimate_gas` then run on that inner provider, so the fillers still set nonce, gas, and chain id.

[`ChainEvent`] and [`ReorgError`] are `non_exhaustive`. Keep a wildcard arm.

`FeedEnded` means the subscription task has stopped. Break out of the loop. The provider still holds the sender after that event, so a later `recv` waits. Shutdown and the last drop are different. They do not emit `FeedEnded`. A receiver you already hold ends with `RecvError::Closed`. An HTTP `watch_blocks` poller that stops does not emit an event. `recv` keeps waiting until you call `shutdown` or drop the last clone.

```rust,no_run
use alloy_provider::{ProviderBuilder, ProviderLayer};
use alloy_reorg_monitor::{ChainEvent, ReorgLayer};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let provider = ReorgLayer::new()
        .lookback(256)
        .layer(ProviderBuilder::new().connect("http://localhost:8545").await?);
    let mut events = provider.spawn_reorg_monitor()?;

    while let Ok(event) = events.recv().await {
        match event {
            ChainEvent::NewBlock { number, hash } => {
                println!("new block {number} {hash}");
            }
            ChainEvent::Fork {
                number,
                new,
                competing,
            } => {
                println!("fork at {number}: {new} beside {competing}");
            }
            ChainEvent::Reorg {
                depth,
                ancestor,
                old_tip,
                new_tip,
                ..
            } => {
                println!("reorg depth {depth} at {ancestor}, from {old_tip} to {new_tip}");
            }
            ChainEvent::DeepReorg {
                number,
                lookback,
                old_tip,
                new_tip,
            } => {
                println!(
                    "deep reorg at {number}, lookback {lookback}, from {old_tip} to {new_tip}"
                );
            }
            ChainEvent::FeedEnded => break,
            _ => {}
        }
    }
    Ok(())
}
```

[`ReorgExt::subscribe_reorgs`] returns another receiver while the detector is running. It returns [`None`] before the first `spawn_reorg_monitor`, and after the detector has stopped.

Failures are [`ReorgError`] values. The task logs them with `tracing` and does not return them. Install a `tracing` subscriber if you want those logs.

## Examples

`watch_mainnet` prints each [`ChainEvent`] on one line. Set `ETH_RPC_URL` to an `http`, `https`, `ws`, or `wss` URL. The process stops when you press Ctrl-C.

```bash
ETH_RPC_URL=http://127.0.0.1:8545 cargo run --example watch_mainnet
```

`anvil_reorg_demo` starts a local Anvil node and replaces a mined block with `evm_snapshot` and `evm_revert`. It prints each `NewBlock`, then the `Reorg` with its depth, ancestor, `old_chain`, and `new_chain`, then the following `NewBlock`. The command exits with an error when `anvil` is not on `PATH`. Install Anvil with `foundryup`.

```bash
cargo run --example anvil_reorg_demo
```

## Events

Seeing the current tip again emits nothing. Seeing any other stored hash emits nothing, unless that report is the provider head and the tip moves.

| Situation | Event |
| --- | --- |
| Header extends the canonical tip | `NewBlock` |
| Parent already has a canonical child, and the tip stays | `Fork` |
| Tip moves to another branch, including a shorter or same-height head | `Reorg` |
| Provider head is an ancestor of the tip | `Reorg`, and `new_chain` is empty |
| Shared parent was pruned, and the retained headers still name it | `Reorg` |
| Parent walk finds no stored ancestor inside the lookback bound | `DeepReorg` |
| Block subscription ends after the transport stops reconnecting | `FeedEnded` |

A header that only extends a side branch, with no canonical sibling, emits nothing.

### NewBlock

[`ChainEvent::NewBlock`] carries `hash` and `number`. The new header extends the previous tip on the same branch.

After a [`ChainEvent::Reorg`] or a [`ChainEvent::DeepReorg`], the next header that extends the new tip is `NewBlock`.

### Fork

[`ChainEvent::Fork`] carries `new`, `competing`, and `number`. `new` is the header that just arrived. `competing` is the parent's canonical child. This header did not become the tip.

### Reorg

[`ChainEvent::Reorg`] means the tip changed, and the new tip does not extend the previous tip. The provider head becomes `new_tip` as soon as it is reported. That includes a head whose number is lower than `old_tip`.

`depth` is `old_chain.len()`. Headers already dropped by pruning are not counted. `ancestor` is the newest shared block the retained headers can name. After pruning drops that block, `ancestor` is the parent hash stored on the oldest retained header of each side. `old_chain` and `new_chain` list only hashes still in the tree, oldest first. `new_chain` ends at `new_tip`. `new_tip` is the provider head when that head moved the tip. A gap-filled ancestor whose number is higher than the old tip can move the tip first. The provider head then arrives as `NewBlock` when it extends that tip. `new_chain` is empty when the new tip is `ancestor`.

### DeepReorg

When the head's parent is not stored, the detector walks parent hashes with `get_block_by_hash` and inserts those headers oldest-first. Each parent hash comes from the previous header, so the walk is serial. The walk stops when it finds a stored parent.

The floor is `number.saturating_sub(lookback)`. The walk fetches a header at that height and connects when its parent is stored. It reseeds when that parent is missing, when a fetched header is below the floor, or after `lookback` fetches with no stored parent. The detector replaces the tree with the new head, emits [`ChainEvent::DeepReorg`], logs [`ReorgError::DeepReorg`], and keeps running. `old_tip` is the tip from before that replacement. `new_tip` and `number` describe the provider head. `lookback` is the configured bound. `ancestor` and the two chains are not known, so this is not [`ChainEvent::Reorg`].

A provider error during the walk, including a timeout or a missing parent, is [`ReorgError::Provider`]. The tree is left as it was. The detector does not reseed.

`lookback` of 0 does not fetch parents. A disconnected head reseeds on that call.

### FeedEnded

[`ChainEvent::FeedEnded`] means the `subscribe_blocks` stream ended and the detector stopped. It does not call `watch_blocks` on that client. Requests on that client fail after the pubsub service stops.

[`ReorgProvider::shutdown`] on any clone aborts the task. Dropping the last clone does the same. That stop does not emit `FeedEnded`, and it does not start polling. A receiver you already hold ends with `RecvError::Closed`. A later `spawn_reorg_monitor` returns `DetectorStopped`.

An HTTP `watch_blocks` stream that ends does not emit `FeedEnded`. The task returns without an event.

## Transport

The detector loads block 0 with `get_block_by_number` before it follows new heads. [`ReorgError::NoGenesis`] or [`ReorgError::Provider`] at that step stops the task. There is no [`ChainEvent`] for a startup failure.

With the `ws` feature, a client that has a pubsub frontend is followed with `subscribe_blocks`. `TransportErrorKind::PubsubUnavailable` falls through to polling, and no event is emitted. Any other `subscribe_blocks` error is logged, and the detector then polls. A client with no pubsub frontend polls from the start. Without the `ws` feature, the detector always polls.

Polling calls Alloy `watch_blocks`. That opens a new-block filter and drains it with `eth_getFilterChanges`. The interval is [`ReorgLayer::poll_interval`]. The default is one second. A live subscription does not use that interval.

Alloy's WebSocket connector reconnects, and the pubsub service sends `eth_subscribe` again for active subscriptions. In alloy-transport-ws 2.7.0 the connector allows 10 reconnect attempts. The first wait is 3 seconds. Each later wait is twice the previous one, until the wait reaches 30 seconds. A non-retryable transport error stops the retries on that attempt. The subscription stream stays open across a successful reconnect. This layer does not change those limits.

Request timeouts are set on the Alloy provider. This layer has no timeout setting.

## Configuration

[`ReorgLayer`] is `non_exhaustive`. Build it with [`ReorgLayer::new`] and the setters. `Default` matches `new`.

`lookback` is how many blocks of the canonical chain to keep behind the tip. The default is 256. Each kept block also retains one same-height sibling. Other blocks on a side chain are dropped, and a later reorg loads them with `get_block_by_hash`. Headers below that window are dropped. Genesis is kept. A `Reorg` lists only headers the tree still holds.

`channel_capacity` is the broadcast buffer. The default is 64. Tokio's `broadcast::channel` panics if the capacity is 0 or above `usize::MAX / 2`. If a receiver falls more than `capacity` messages behind, `recv` returns `RecvError::Lagged`. The next `recv` returns a later event. The quick start loop stops on that error.

`poll_interval` is the `watch_blocks` period. The default is one second. It does not apply to a live `subscribe_blocks` subscription.

```rust
use std::time::Duration;
use alloy_reorg_monitor::ReorgLayer;

let layer = ReorgLayer::new()
    .lookback(256)
    .channel_capacity(64)
    .poll_interval(Duration::from_secs(1));
let _ = layer;
```

Ethereum header types implement [`HeaderHash`]. Implement that trait for a custom network whose header type does not already implement it. The layer requires `HeaderResponse: BlockHeader + HeaderHash`.

## Compared with `watch_canonical_blocks_from`

Alloy's [`Provider::watch_canonical_blocks_from`](https://docs.rs/alloy-provider/2.7.0/alloy_provider/trait.Provider.html#method.watch_canonical_blocks_from) has been on `Provider` since alloy 2.2. This crate depends on alloy 2.7. The behavior below is `alloy-provider` 2.7.0.

That method wraps `watch_blocks_from`. The inner stream fetches `eth_getBlockByNumber` in height order, starting at the block number you pass. When it is caught up, it polls the head tag. The default tag is `latest`. You can pass `finalized` or another tag. It does not call `subscribe_blocks`. The inner stream does not yield two blocks at the same height. If the head number drops below the next height, the stream waits and polls again. It does not report a shorter head by itself.

`.canonical()` checks parent hashes against a retained buffer. The default `max_reorg_depth` is 64. A value of 0 is clamped to 1. On a reorg inside that buffer, the stream yields `CanonicalEvent::Removed` for each rolled-back block, newest first, then `CanonicalEvent::Added` for the new segment. You can request transaction hashes or full transaction bodies. When a reorg empties the buffer, the stream yields `Removed` for the blocks it still held, then the transport error `Deep reorg detected; no canonical history retained.`, and then it ends. It does not reseed.

Use `watch_canonical_blocks_from` when you want the canonical chain from a chosen height, the block body on each event, and `Removed` plus `Added` for a reorg inside the buffer. A reorg past the buffer is a failed stream. Following `finalized` is a `block_tag` on that builder. This crate has no finality tag.

Use this crate when the provider head should become the tip as soon as it is reported, including when that head is shorter. You also get `Fork` when the new header's parent already has a canonical child and the tip stays, the retained hash chains on `Reorg`, and a detector that emits `DeepReorg`, reseeds, and keeps running. A pubsub client is followed with `subscribe_blocks` until that subscription ends.

Alloy's `watch_canonical_logs_from` is the log stream with the same kind of canonical reconciliation. This crate does not emit logs or receipts.

## Versions

The `rust-version` field is 1.94.1. That is the minimum supported Rust version, and it is the `rust-version` of `alloy-provider` 2.7.0.

`Cargo.toml` requires `alloy-provider`, `alloy-network`, `alloy-transport`, `alloy-rpc-types`, and `alloy-consensus` at version `2.7`. Cargo treats that as `>=2.7.0, <3.0.0`. This crate is written against the 2.7.0 sources. `alloy-primitives` is `1.7`. `alloy-provider` 2.7.0 depends on `alloy-primitives` 1.6, which stays on the 1.x line.

An alloy 2.x bump that does not change a public type of this crate is a `Cargo.toml` edit and a changelog entry. A bump that changes a public type, and any move to alloy 3, is a breaking release. Before 1.0, semantic versioning records that break as a new minor version. The minimum supported Rust version changes when alloy's `rust-version` changes. That move is a changelog entry too.

## Out of scope

This crate does not follow a finality tag. A subscription is Alloy `newHeads`. Polling is the new-block filter. Neither is `safe` or `finalized`.

Events carry header hashes and block numbers. They do not carry logs, receipts, transactions, or account state.

The tree is stored in memory. A new process loads genesis and follows the live head. `DeepReorg` drops the previous tree.

There is no replay from a chosen height. The parent walk only connects a new head to a header already stored, and `lookback` caps that walk.

Timeouts and reconnect limits are configured on the Alloy provider and its connector.

## Tests

`cargo test --all-features` runs the library tests, the Anvil feed tests, and the documentation tests.

`tests/anvil_feed.rs` checks HTTP and WebSocket feeds against Anvil. A test returns immediately when `anvil` is not on `PATH`. Set `ANVIL_REQUIRED` when a missing binary should fail the run. CI does that.

```text
ANVIL_REQUIRED=1 cargo test --all-features --test anvil_feed
```

## License

Licensed under either of

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE) or <http://www.apache.org/licenses/LICENSE-2.0>)
- MIT license ([LICENSE-MIT](LICENSE-MIT) or <http://opensource.org/licenses/MIT>)

at your option.

Unless you explicitly state otherwise, any contribution intentionally submitted for inclusion in the work by you, as defined in the Apache-2.0 license, shall be dual licensed as above, without any additional terms or conditions.

## Contributing

See `CONTRIBUTING.md`.
