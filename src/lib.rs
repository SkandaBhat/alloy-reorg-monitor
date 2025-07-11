//! # Alloy Reorg Monitor
//!
//! Fast, memory-efficient blockchain reorganization detection for Ethereum.
//!
//! ## Features
//! - Arena-based block tree for O(1) insertions
//! - Memory-bounded operation with automatic pruning
//! - Simple async API with tokio
//! - Extension trait for seamless integration
//!
//! ## Example
//! ```no_run
//! use alloy_reorg_monitor::ReorgMonitorExt;
//! use alloy_provider::ProviderBuilder;
//!
//! #[tokio::main]
//! async fn main() -> Result<(), Box<dyn std::error::Error>> {
//!     let provider = ProviderBuilder::new()
//!         .on_builtin("https://eth.llamarpc.com")
//!         .await?;
//!
//!     let mut handle = provider
//!         .reorg_monitor()
//!         .lookback(256)
//!         .spawn()
//!         .await?;
//!
//!     while let Ok(event) = handle.event_rx.recv().await {
//!         println!("Reorg detected! Depth: {}", event.depth);
//!     }
//!
//!     Ok(())
//! }
//! ```

#![warn(missing_docs)]
#![forbid(unsafe_code)]

mod builder;
mod detector;
mod error;
mod monitor;
mod tree;
mod types;

pub use builder::ReorgMonitorBuilder;
pub use error::{ReorgError, Result};
pub use types::{Config, ReorgEvent, ForkEvent, NewBlockEvent, ChainEvent, ReorgMonitorHandle};

use alloy_network::Ethereum;
use alloy_provider::Provider;

/// Extension trait for providers to easily create reorg monitors
pub trait ReorgMonitorExt: Provider<Ethereum> + Sized + 'static {
    /// Create a reorg monitor builder for this provider
    fn reorg_monitor(self) -> ReorgMonitorBuilder {
        ReorgMonitorBuilder::new().provider(self)
    }
}

impl<P> ReorgMonitorExt for P where P: Provider<Ethereum> + 'static {}

// Re-export for convenience
pub use alloy_consensus::Block;
pub use alloy_primitives::B256;

// Internal modules
pub use detector::Detector;
use monitor::ReorgMonitor;
use tree::BlockTree;
use types::{ControlMsg};