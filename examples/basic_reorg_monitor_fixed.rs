use alloy_provider::{ProviderBuilder, ProviderLayer};
use alloy_reorg_monitor::{ChainEvent, ReorgLayer};
use anyhow::Result;

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt::init();

    let rpc = std::env::args().nth(1).unwrap_or_else(|| {
        eprintln!("Usage: {} <RPC_URL>", std::env::args().next().unwrap());
        eprintln!("Using default: http://localhost:8545");
        "http://localhost:8545".to_string()
    });

    println!("Connecting to: {}", rpc);

    let base_provider = ProviderBuilder::new().connect(&rpc).await?;

    let layer = ReorgLayer::new();
    let reorg_provider = layer.layer(base_provider);

    let mut events = reorg_provider.spawn_reorg_monitor()?;

    println!("Monitoring for reorgs...");

    while let Ok(event) = events.recv().await {
        match event {
            ChainEvent::NewBlock { hash, number } => {
                println!("New block #{} {}", number, hash);
            }
            ChainEvent::Fork {
                new,
                competing,
                number,
            } => {
                println!("Fork detected at height {}!", number);
                println!("  New block: {}", new);
                println!("  Competing: {}", competing);
            }
            ChainEvent::Reorg {
                depth,
                old_tip,
                new_tip,
                ..
            } => {
                println!("REORG DETECTED! Depth: {} blocks", depth);
                println!("  Old tip: {}", old_tip);
                println!("  New tip: {}", new_tip);
            }
            ChainEvent::DeepReorg {
                old_tip,
                new_tip,
                number,
                lookback,
            } => {
                println!("DEEP REORG at #{} beyond lookback {}", number, lookback);
                println!("  Old tip: {}", old_tip);
                println!("  New tip: {}", new_tip);
            }
            _ => {}
        }
    }

    Ok(())
}
