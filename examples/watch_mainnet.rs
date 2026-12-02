#[path = "support/line.rs"]
mod line;

use alloy_provider::{ProviderBuilder, ProviderLayer};
use alloy_reorg_monitor::{ChainEvent, ReorgLayer};
use tokio::sync::broadcast::error::RecvError;

fn rpc_url() -> String {
    let url = std::env::var("ETH_RPC_URL").unwrap_or_default();
    let url = url.trim();
    if url.is_empty() {
        eprintln!("ETH_RPC_URL is unset. Set it to an http(s) or ws(s) URL.");
        eprintln!("Example: ETH_RPC_URL=http://127.0.0.1:8545 cargo run --example watch_mainnet");
        std::process::exit(1);
    }
    if !(url.starts_with("http://")
        || url.starts_with("https://")
        || url.starts_with("ws://")
        || url.starts_with("wss://"))
    {
        eprintln!("ETH_RPC_URL must start with http://, https://, ws://, or wss://. Got {url}");
        std::process::exit(1);
    }
    url.to_string()
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_max_level(tracing::Level::ERROR)
        .init();

    let url = rpc_url();
    let provider = ReorgLayer::new().layer(ProviderBuilder::new().connect(&url).await?);
    let mut events = provider.spawn_reorg_monitor()?;

    loop {
        tokio::select! {
            result = tokio::signal::ctrl_c() => {
                result?;
                println!("shutting down");
                provider.shutdown();
                break;
            }
            incoming = events.recv() => {
                match incoming {
                    Ok(event) => {
                        let ended = matches!(event, ChainEvent::FeedEnded);
                        println!("{}", line::chain_event_line(&event));
                        if ended {
                            break;
                        }
                    }
                    Err(RecvError::Closed) => {
                        println!("feed closed");
                        break;
                    }
                    Err(RecvError::Lagged(skipped)) => {
                        println!("lagged {skipped}");
                    }
                }
            }
        }
    }

    Ok(())
}
