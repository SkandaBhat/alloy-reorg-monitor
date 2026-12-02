# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Changed
- Depend on alloy 2.7. `alloy-primitives` stays on 1.7 because alloy 2.7 still requires `^1.6`.
- Set the minimum supported Rust version to 1.94.1.
- Remove direct dependencies that the crate does not call.
- `ReorgLayer` fields are private. Set them with `lookback`, `channel_capacity`, and `gap_batch`.
- `ChainEvent` and `ReorgError` are `non_exhaustive`.
- Detector failures are `ReorgError` values. Provider failures keep `alloy_transport::TransportError`.
- `EventReceiver` is re-exported from the crate root.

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