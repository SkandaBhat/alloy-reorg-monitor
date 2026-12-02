# WebSocket Subscription Limitation

## Issue

When using WebSocket URLs with the reorg monitor, you may encounter the error:
```
PubSub not available on this transport
```

This happens even though you're using a WebSocket connection that should support subscriptions.

## Root Cause

The issue stems from type erasure when the provider is boxed as `Box<dyn Provider<Ethereum>>`. When a provider is boxed:

1. The concrete transport type information is lost
2. The provider cannot determine at runtime if it supports pubsub
3. The `subscribe_blocks()` method falls back to returning an error

## Current Behavior

When a WebSocket URL is detected, the monitor will:
1. Attempt to use WebSocket subscriptions
2. Log a warning about the limitation
3. Automatically fall back to polling mode

## Workarounds

### 1. Use HTTP Polling (Recommended for now)

Simply use an HTTP endpoint instead of WebSocket:
```rust
let handle = ReorgMonitorBuilder::new()
    .endpoint("https://eth-mainnet.g.alchemy.com/v2/your-key")
    .poll_interval_ms(2000)  // Poll every 2 seconds
    .spawn()
    .await?;
```

### 2. Use the Provider Extension Trait

The extension trait approach preserves more type information:
```rust
use alloy_provider::ProviderBuilder;
use alloy_reorg_monitor::ReorgMonitorExt;

let provider = ProviderBuilder::new()
    .connect("ws://localhost:8545")
    .await?;

let handle = provider
    .reorg_monitor()
    .spawn()
    .await?;
```

However, this still boxes the provider internally and may have the same limitation.

## Future Solution

A proper fix would require one of:

1. **Generic Monitor**: Make `ReorgMonitor` generic over the provider type to preserve transport information
2. **Runtime Detection**: Implement runtime transport detection in the provider
3. **Trait Object Safety**: Work with the Alloy team to make pubsub methods work properly with trait objects

## Performance Impact

The fallback to polling is not a significant issue for most use cases:
- Polling is still efficient with proper intervals (1-5 seconds)
- The monitor uses smart polling that only fetches new blocks
- Memory usage and CPU impact remain minimal

## Monitoring Transport Usage

Enable debug logging to see which transport method is being used:
```bash
RUST_LOG=alloy_reorg_monitor=info cargo run --example websocket_demo
```

You'll see messages like:
- "Successfully subscribed to blocks via WebSocket/IPC" - Using subscriptions
- "Starting block monitoring with polling/filtering" - Using polling fallback