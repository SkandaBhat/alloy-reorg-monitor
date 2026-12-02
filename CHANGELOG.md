# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added
- `examples/watch_mainnet.rs` prints each `ChainEvent` from `ETH_RPC_URL` until Ctrl-C.
- `examples/anvil_reorg_demo.rs` forces an Anvil reorg with `evm_snapshot` and `evm_revert` and prints the events.
- `ReorgLayer::poll_interval` sets the `watch_blocks` interval. The default is 1 second. A live `subscribe_blocks` subscription ignores it.
- `ReorgProvider::shutdown` stops the detector from any clone, including a call made before the first spawn. Dropping the last clone does the same. Neither starts polling or emits `FeedEnded`. A receiver you already hold ends with `RecvError::Closed`. A later `spawn_reorg_monitor` returns `DetectorStopped` and does not start another detector.
- Providers with a pubsub frontend use `subscribe_blocks`. Providers without pubsub poll from the start.
- `ChainEvent::FeedEnded` and `ReorgError::FeedEnded` when a block subscription ends. Alloy's WebSocket transport reconnects and resubscribes while its retries last. The stream stays open across those reconnects. When it ends, the detector emits the event, logs the error, and stops. It does not call `watch_blocks`.
- `ReorgError::DeepReorg` when a parent walk reaches the lookback window without a stored ancestor. The detector logs it, reseeds from that head, and keeps monitoring.
- `ChainEvent::DeepReorg` for that head. It carries the previous canonical tip, the new head, and the lookback bound. A running monitor emits it when a replacement head cannot reconnect inside `lookback` after the shared ancestor was pruned. The next extension is `NewBlock`.

### Changed
- A missing parent is filled by walking `get_block_by_hash` back to a stored block, then inserting those headers oldest-first. The walk is serial. `lookback` caps it.
- `ReorgError::Provider` covers a failed parent fetch, including a request timeout. The tree is left unchanged. The display text no longer says the failure was genesis.
- `ChainEvent::Reorg` includes `ancestor`, `old_chain`, and `new_chain`. `new_chain` is empty when the head moves back onto the ancestor.
- Depend on alloy 2.7. `alloy-primitives` stays on 1.7 because alloy 2.7 still requires `^1.6`.
- Set the minimum supported Rust version to 1.94.1.
- Remove direct dependencies that the crate does not call.
- `ReorgLayer` fields are private. Set them with `lookback` and `channel_capacity`.
- `ChainEvent` and `ReorgError` are `non_exhaustive`.
- Detector failures are `ReorgError` values. Provider failures keep `alloy_transport::TransportError`.
- `EventReceiver` is re-exported from the crate root.

### Fixed
- Clones of a `ReorgProvider` share one detector. `spawn_reorg_monitor` starts it once. `shutdown` on a clone stops it. The detector keeps running until the last clone drops. Shutdown is permanent. A later spawn returns `DetectorStopped`.
- `ReorgProvider` forwards transaction send, fill, call, and gas estimate methods to the inner provider. Fillers under this layer still run on `send_transaction`.
- Fork and reorg classification. A sibling that does not become the tip emits `Fork`. The canonical tip is the provider's latest head, so a shorter head reorgs as soon as that head is reported. `Reorg.new_chain` ends at that head, and the next extension is `NewBlock`. A block that is not a reported head still reorgs when its number is strictly higher, and equal height keeps the first-seen tip. `Reorg.depth` is the number of canonical blocks removed.
- Seeing a stored hash again emits nothing and does not create a second child. Reporting that hash as the provider head emits `Reorg` only when the tip moves.
- A reorg after pruning no longer panics when the common ancestor was dropped. `ancestor` is that block's hash, taken from the retained headers' parent hash. Reporting the pruned ancestor as the head again keeps that block as `ancestor` and leaves `new_chain` empty. Inserting that block again links the retained children that name it.
- `EventReceiver` docs. `subscribe_reorgs` returns `Option<EventReceiver>`.

### Removed
- `examples/basic_reorg_monitor.rs` and `examples/basic_reorg_monitor_fixed.rs`.
- `ReorgLayer::gap_batch`. Each parent hash comes from the previous header, so the walk cannot batch. Zero skipped the walk and reseeded.

## [0.1.0] - 2025-01-10

### Added
- Initial release of alloy-reorg-monitor
- Arena-based block tree with O(1) insertions
- Memory-bounded operation with automatic pruning
- Three event types: NewBlock, Fork, and Reorg
- Extension trait for seamless Alloy provider integration
- Automatic chain gap detection and recovery
- Configurable lookback window and polling intervals
- Example demonstrating reorg detection with Anvil

### Features
- High-performance block tree implementation
- Real-time fork and reorganization detection
- Smart recovery from chain gaps
- Comprehensive event system for monitoring chain state

[Unreleased]: https://github.com/SkandaBhat/alloy-reorg-monitor/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/SkandaBhat/alloy-reorg-monitor/releases/tag/v0.1.0