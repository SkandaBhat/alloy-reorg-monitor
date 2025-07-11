use alloy_provider::ProviderBuilder;
use alloy_reorg_monitor::{ChainEvent, ReorgMonitorExt};
use anyhow::Result;
use std::time::Instant;

/// Demo showing how to detect reorgs on Anvil
///
/// To trigger a reorg on Anvil:
/// 1. Start this monitor
/// 2. In another terminal, use:
///    - `cast rpc anvil_reorg <common_ancestor> <fork_blocks>` to trigger a reorg
///    - Example: `cast rpc anvil_reorg 5 3` reorgs from block 5 with 3 new blocks
#[tokio::main]
async fn main() -> Result<()> {
    // Initialize logging with debug level
    // std::env::set_var("RUST_LOG", "alloy_reorg_monitor=debug");
    tracing_subscriber::fmt::init();

    println!("🚀 Starting Anvil reorg monitor...");
    println!("Make sure Anvil is running on http://127.0.0.1:8545");
    println!();
    println!("To trigger a reorg, use:");
    println!("  cast rpc anvil_reorg <common_block> <new_blocks>");
    println!("  Example: cast rpc anvil_reorg 5 3");
    println!();

    // Create provider - using local Anvil instance
    let provider = ProviderBuilder::new()
        .connect("http://127.0.0.1:8545")
        .await?;

    // Spawn monitor with aggressive polling for demo
    let handle = provider
        .reorg_monitor()
        .lookback(50)
        .poll_interval_ms(250) // Poll every 100ms for quick detection
        .spawn()
        .await?;

    println!("✅ Monitor started, waiting for events...");

    let mut block_count = 0;
    let start_time = Instant::now();

    // Process events
    while let Ok(event) = handle.event_rx.recv().await {
        match event {
            ChainEvent::Reorg(reorg) => {
                println!("\n🔄 REORG DETECTED!");
                println!("  Depth: {} blocks", reorg.depth);
                println!(
                    "  Common ancestor: {} at height {}",
                    reorg.ancestor, reorg.ancestor_height
                );
                println!("  Old chain: {} blocks", reorg.old_chain.len());
                println!("  New chain: {} blocks", reorg.new_chain.len());

                // Show affected block numbers
                if !reorg.old_chain.is_empty() {
                    let old_nums: Vec<_> = reorg
                        .old_chain
                        .iter()
                        .map(|b| b.header.inner.number)
                        .collect();
                    println!("  Old blocks: {:?}", old_nums);
                }

                if !reorg.new_chain.is_empty() {
                    let new_nums: Vec<_> = reorg
                        .new_chain
                        .iter()
                        .map(|b| b.header.inner.number)
                        .collect();
                    println!("  New blocks: {:?}", new_nums);
                }
            }
            ChainEvent::Fork(fork) => {
                println!("\n🍴 FORK DETECTED!");
                println!("  Height: {}", fork.competing_block.header.number);
                println!("  Competing block: {}", fork.competing_block.header.hash);
                println!("  Canonical block: {}", fork.canonical_block.header.hash);
                println!(
                    "  Fork point: {} at height {}",
                    fork.fork_point, fork.fork_height
                );
            }
            ChainEvent::NewBlock(new_block) => {
                block_count += 1;
                let elapsed = start_time.elapsed().as_secs();
                let bps = if elapsed > 0 {
                    block_count as f64 / elapsed as f64
                } else {
                    0.0
                };

                println!(
                    "⬜ Block {}: {} (tip extension: {}) [{} blocks, {:.2} blocks/sec]",
                    new_block.block.header.number,
                    new_block.block.header.hash,
                    if new_block.is_tip_extension {
                        "yes"
                    } else {
                        "gap fill"
                    },
                    block_count,
                    bps
                );
            }
        }
    }

    Ok(())
}
