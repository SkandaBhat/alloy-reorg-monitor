# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.1.1] - 2026-12-03

### Changed

- The fork tree is keyed by block hash. `smallvec` and `hashbrown` are no longer direct dependencies.
- The crate docs state each reorg rule once: the tip rule, what lookback keeps, and when a failed `subscribe_blocks` falls through to polling.
- The tests keep one case for each reorg, fork, and prune rule, including an in-window fork that survives a second prune.
- The public API is unchanged from 0.1.0.

## [0.1.0] - 2026-12-03

### Added

- `alloy-reorg-monitor` is an Alloy provider layer that follows the provider head and emits `ChainEvent` values.
- `ReorgLayer` builds a `ReorgProvider`. Clones share one detector. `spawn_reorg_monitor` returns an `EventReceiver`. `subscribe_reorgs` returns another receiver while that detector is running.
- `ChainEvent` has variants `NewBlock`, `Fork`, `Reorg`, `DeepReorg`, and `FeedEnded`. `ChainEvent` and `ReorgError` are `non_exhaustive`.
- Transaction sends, fills, calls, and gas estimates run on the inner provider.
- With the default `ws` feature, a pubsub client is followed with `subscribe_blocks`. The detector polls when that subscription is unavailable, and it always polls when `ws` is off. The default poll interval is 1 second.
- A reorg past the lookback window reseeds from that head, emits `DeepReorg`, and keeps running. The default lookback is 256 headers. The default event buffer is 64.
- `ReorgProvider::shutdown` stops the detector for the rest of that provider's life, including a call before the first spawn. A later `spawn_reorg_monitor` returns `DetectorStopped`. Dropping the last clone stops the detector. Neither stop emits `FeedEnded`.
- `examples/watch_mainnet.rs` prints each `ChainEvent` from `ETH_RPC_URL`. Ctrl-C shuts the detector down. `examples/anvil_reorg_demo.rs` starts Anvil and forces a reorg with `evm_snapshot` and `evm_revert`.
- The minimum supported Rust version is 1.94.1. The crate depends on alloy 2.7.

[0.1.1]: https://github.com/SkandaBhat/alloy-reorg-monitor/releases/tag/v0.1.1
[0.1.0]: https://github.com/SkandaBhat/alloy-reorg-monitor/releases/tag/v0.1.0
