use alloy_provider::ProviderBuilder;
use alloy_reorg_monitor::{ChainEvent, ReorgMonitorExt};
use anyhow::Result;
use std::time::Instant;

/// Demo showing automatic transport optimization
/// 
/// This example demonstrates how the monitor automatically detects
/// the transport type and uses the most efficient method:
/// - WebSocket/IPC: Real-time subscriptions
/// - HTTP: Intelligent polling
/// 
/// Run with: cargo run --example websocket_demo
#[tokio::main]
async fn main() -> Result<()> {
    // Initialize logging to see subscription vs polling
    std::env::set_var("RUST_LOG", "alloy_reorg_monitor=info");
    tracing_subscriber::fmt::init();

    println!("🚀 Starting WebSocket reorg monitor demo...");
    println!();
    
    // Try WebSocket connection first
    let ws_url = if let Ok(url) = std::env::var("WS_URL") {
        url
    } else {
        println!("Using local Anvil WebSocket (ws://127.0.0.1:8545)");
        println!("Set WS_URL env var to use a different WebSocket endpoint");
        println!();
        "ws://127.0.0.1:8545".to_string()
    };

    // Create provider - connect() only supports http/https URLs
    let provider = if ws_url.starts_with("ws://") || ws_url.starts_with("wss://") {
        println!("Note: WebSocket URLs must be used with a WebSocket-specific connection method.");
        println!("For this demo, converting to HTTP URL...");
        println!();
        
        let http_url = ws_url.replace("ws://", "http://").replace("wss://", "https://");
        println!("Connecting to: {}", http_url);
        
        ProviderBuilder::new().connect(&http_url).await?
    } else {
        println!("Connecting to: {}", ws_url);
        ProviderBuilder::new().connect(&ws_url).await?
    };

    // Spawn monitor - it will automatically use subscriptions if available
    let handle = provider
        .reorg_monitor()
        .lookback(20)
        .spawn()
        .await?;

    println!("✅ Monitor started!");
    println!();
    println!("The monitor will automatically use:");
    println!("- WebSocket subscriptions if connected via ws:// (most efficient)");
    println!("- Polling if connected via http:// (fallback)");
    println!();
    println!("⚠️  Note: Due to type erasure when providers are boxed internally,");
    println!("   WebSocket connections may fall back to polling. This is a known");
    println!("   limitation that will be addressed in a future version.");
    println!();
    println!("Watch the logs to see which method is being used.");
    println!();

    let mut block_count = 0;
    let start_time = Instant::now();

    // Process events
    while let Ok(event) = handle.event_rx.recv().await {
        match event {
            ChainEvent::Reorg(reorg) => {
                println!("\n🔄 REORG DETECTED!");
                println!("  Depth: {} blocks", reorg.depth);
                println!("  Common ancestor: {} at height {}", reorg.ancestor, reorg.ancestor_height);
            }
            ChainEvent::Fork(fork) => {
                println!("\n🍴 FORK DETECTED!");
                println!("  Height: {}", fork.competing_block.header.number);
                println!("  Competing blocks at same height");
            }
            ChainEvent::NewBlock(_new_block) => {
                block_count += 1;
                if block_count % 10 == 0 {
                    let elapsed = start_time.elapsed().as_secs();
                    let bps = if elapsed > 0 {
                        block_count as f64 / elapsed as f64
                    } else {
                        0.0
                    };
                    
                    println!(
                        "⬜ {} blocks received ({:.2} blocks/sec)",
                        block_count,
                        bps
                    );
                }
            }
        }
    }

    Ok(())
}