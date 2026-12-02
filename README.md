# Alloy Reorg Monitor

[![Crates.io](https://img.shields.io/crates/v/alloy-reorg-monitor.svg)](https://crates.io/crates/alloy-reorg-monitor)
[![Documentation](https://docs.rs/alloy-reorg-monitor/badge.svg)](https://docs.rs/alloy-reorg-monitor)
[![MIT licensed](https://img.shields.io/badge/license-MIT-blue.svg)](./LICENSE-MIT)
[![Apache licensed](https://img.shields.io/badge/license-Apache-blue.svg)](./LICENSE-APACHE)

> The crate at the repository root is the ProviderLayer rewrite that v0.1 will ship. This README still describes the previous API. A later pull request replaces this README.

Fast, memory-efficient blockchain reorganization detection for Ethereum built on [Alloy](https://github.com/alloy-rs/alloy).

## Features

- 🚀 **High Performance**: Arena-based block tree with O(1) insertions
- 💾 **Memory Efficient**: Automatic pruning with configurable lookback window
- 🔄 **Real-time Detection**: Instant detection of forks and reorganizations
- 📊 **Comprehensive Events**: Track new blocks, forks, and confirmed reorgs
- 🛠️ **Simple API**: Extension trait for seamless integration with Alloy providers
- 🔧 **Flexible Configuration**: Customizable polling intervals and channel sizes
- 🚦 **Smart Recovery**: Automatic chain gap detection and recovery

## Installation

```toml
[dependencies]
alloy-reorg-monitor = "0.1"
```

## Quick Start

```rust
use alloy_provider::ProviderBuilder;
use alloy_reorg_monitor::{ReorgMonitorExt, ChainEvent};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Create a provider
    let provider = ProviderBuilder::new()
        .connect("https://eth.llamarpc.com")
        .await?;

    // Spawn the monitor
    let handle = provider
        .reorg_monitor()
        .lookback(256)  // Keep 256 blocks of history
        .spawn()
        .await?;

    // Process events
    while let Ok(event) = handle.event_rx.recv().await {
        match event {
            ChainEvent::NewBlock(block) => {
                println!("New block: {} at height {}", 
                    block.block.header.hash,
                    block.block.header.number
                );
            }
            ChainEvent::Fork(fork) => {
                println!("Fork detected at height {}!", 
                    fork.competing_block.header.number
                );
            }
            ChainEvent::Reorg(reorg) => {
                println!("Reorg confirmed! Depth: {} blocks", reorg.depth);
            }
        }
    }

    Ok(())
}
```

## Architecture

### Block Tree Structure

The monitor uses an arena-based block tree for efficient storage and retrieval:

```
        [Block 100] <- best tip
           /    \
    [Block 99]  [Block 99'] <- competing fork
         |
    [Block 98]
```

### Event Types

1. **`NewBlock`**: Emitted when a new block extends the canonical chain
2. **`Fork`**: Emitted when competing blocks are detected at the same height
3. **`Reorg`**: Emitted when a reorganization is confirmed (new chain becomes longer)

## Advanced Usage

### Configuration Options

```rust
let handle = provider
    .reorg_monitor()
    .lookback(128)           // Number of blocks to keep in memory
    .channel_size(64)        // Event channel capacity
    .poll_interval_ms(1000)  // Polling frequency for HTTP providers
    .spawn()
    .await?;
```

### Manual Control

For more control over the monitor lifecycle:

```rust
let (monitor, handle) = provider
    .reorg_monitor()
    .lookback(256)
    .build()
    .await?;

// Run in your own task
tokio::spawn(async move {
    if let Err(e) = monitor.run().await {
        eprintln!("Monitor error: {}", e);
    }
});

// Shutdown gracefully
handle.shutdown().await?;
```

## Chain Gap Recovery

The monitor automatically handles chain gaps when:
- Starting up on an already-running chain
- Recovering from network interruptions
- Resuming after downtime

When a gap is detected, the monitor will:
1. Walk parent hashes with `get_block_by_hash`, fetching at most `lookback` missing parents. The walk is serial.
2. Insert those parents oldest-first.
3. Emit fork and reorg events once the chain is connected.

A header at `head.number - lookback` is still inside the window.
One header below that, with no stored ancestor, is `ReorgError::DeepReorg`.
The monitor emits `ChainEvent::DeepReorg` with the previous tip, the new head, and the lookback bound.
It logs that error, reseeds the tree from the new head, and keeps running.
A provider timeout is `ReorgError::Provider` and does not reseed.

## Testing with Anvil

Test reorganization detection using Anvil:

```bash
# Start Anvil
anvil

# In another terminal, run the example
cargo run --example anvil_reorg_demo

# Trigger a reorg
cast rpc anvil_reorg 5 3
```

## Performance Considerations

- **Memory Usage**: Proportional to the lookback depth (default: 128 blocks)
- **Network Requests**: One per poll interval in normal operation
- **Event Processing**: O(1) for block insertions, O(depth) for reorg detection

### Transport Optimization

A provider with a pubsub frontend is followed with `subscribe_blocks`.
Other providers are polled with `watch_blocks` at `poll_interval` (default 1 second).
`poll_interval` does not change a live subscription.
Alloy's WebSocket transport reconnects and resubscribes while its retries last.
The subscription stream stays open across those reconnects.
When the stream ends, the detector emits `ChainEvent::FeedEnded` and stops.
It does not poll that client.
`shutdown` and dropping the provider that spawned the detector stop the task and do not start polling.
Request timeouts stay on the Alloy provider. This layer has no timeout knob.

## Contributing

Contributions are welcome! Please see [CONTRIBUTING.md](CONTRIBUTING.md) for guidelines.

## License

This project is dual-licensed under either:

- MIT license ([LICENSE-MIT](LICENSE-MIT) or http://opensource.org/licenses/MIT)
- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE) or http://www.apache.org/licenses/LICENSE-2.0)

at your option.

## Acknowledgments

Built with [Alloy](https://github.com/alloy-rs/alloy) - the next-generation Ethereum library for Rust.