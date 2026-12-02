# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.1.0] - Unreleased

### Added

- `ReorgLayer` is an Alloy `ProviderLayer`. `ReorgLayer::layer` returns a `ReorgProvider`.
- Clones share one detector. The first `ReorgProvider::spawn_reorg_monitor` starts it and returns an `EventReceiver`. A later call on any clone returns another receiver for that detector.
- `ReorgExt::subscribe_reorgs` returns a receiver while the detector is running. It returns `None` before the first spawn and after the detector stops.
- `ReorgProvider` forwards transaction send, fill, call, and gas estimate to the inner provider.
- `ChainEvent` is `non_exhaustive`. The variants are `NewBlock`, `Fork`, `Reorg`, `DeepReorg`, and `FeedEnded`.
- The provider head is the canonical tip, including a shorter head. `NewBlock` extends that tip. `Fork` is a sibling that does not become the tip. `Reorg` is a move onto another branch. `new_chain` is empty when the new tip is the ancestor. `depth` is the number of canonical blocks removed that the tree still holds.
- `ReorgError` is `non_exhaustive`. The variants are `Provider`, `NoGenesis`, `WatchBlocks`, `FeedEnded`, and `DeepReorg`. The task logs a `ReorgError` with `tracing`. `spawn_reorg_monitor` does not return it.
- The detector loads block 0 before it follows heads. `NoGenesis` or `Provider` at that step stops the task, and no `ChainEvent` is emitted.
- With the `ws` feature, a client that has a pubsub frontend is followed with `subscribe_blocks`. `TransportErrorKind::PubsubUnavailable` falls through to polling and emits no event. Any other subscribe error is logged, and the detector then polls. A client with no pubsub frontend polls from the start. Without the `ws` feature, the detector always polls.
- Polling uses `watch_blocks`. `ReorgLayer::poll_interval` sets that period. The default is 1 second. A live `subscribe_blocks` subscription does not use this interval.
- `ReorgLayer::new` and `Default` keep 256 headers behind the tip (`lookback`) and buffer 64 events (`channel_capacity`).
- A missing parent is filled by a serial `get_block_by_hash` walk, and `lookback` caps that walk. A `lookback` of 0 does not fetch parents. If the walk finds no stored ancestor, the detector logs `ReorgError::DeepReorg`, emits `ChainEvent::DeepReorg`, reseeds from that head, and keeps running. A provider error during the walk leaves the tree unchanged.
- When a `subscribe_blocks` stream ends, the detector emits `FeedEnded`, logs `ReorgError::FeedEnded`, and stops. It does not call `watch_blocks`. Alloy reconnects that subscription while its own retries last. An HTTP `watch_blocks` stream that ends does not emit `FeedEnded`.
- `ReorgProvider::shutdown` on any clone stops the detector for the rest of that provider's life, including a call made before the first spawn. Dropping the last clone stops it the same way. Neither emits `FeedEnded` or starts polling. An existing receiver ends with `RecvError::Closed`. A later `spawn_reorg_monitor` returns `DetectorStopped`. Apply `ReorgLayer::layer` again for a new detector.
- `examples/watch_mainnet.rs` prints each `ChainEvent` from `ETH_RPC_URL` until Ctrl-C. `examples/anvil_reorg_demo.rs` starts Anvil, forces a reorg with `evm_snapshot` and `evm_revert`, and prints the events.
- The minimum supported Rust version is 1.94.1. The crate depends on alloy 2.7.

[0.1.0]: https://github.com/SkandaBhat/alloy-reorg-monitor/releases/tag/v0.1.0
