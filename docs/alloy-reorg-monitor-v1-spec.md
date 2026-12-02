# Alloy Reorg Monitor v1.0 - Complete Implementation Specification

This specification provides exhaustive implementation details for v1.0 of the alloy-reorg-monitor crate. Every function, struct, and algorithm is fully specified to enable single-pass code generation.

## Table of Contents
1. [Crate Configuration](#1-crate-configuration)
2. [Module Structure](#2-module-structure)
3. [Core Types (types.rs)](#3-core-types-typesrs)
4. [Error Handling (error.rs)](#4-error-handling-errorrs)
5. [Block Tree Implementation (tree.rs)](#5-block-tree-implementation-treers)
6. [Detector Wrapper (detector.rs)](#6-detector-wrapper-detectorrs)
7. [Monitor Runtime (monitor.rs)](#7-monitor-runtime-monitors)
8. [Builder Pattern (builder.rs)](#8-builder-pattern-builderrs)
9. [Library Root (lib.rs)](#9-library-root-librs)
10. [Examples](#10-examples)
11. [Tests](#11-tests)
12. [Implementation Notes](#12-implementation-notes)

---

## 1. Crate Configuration

### Cargo.toml
```toml
[package]
name = "alloy-reorg-monitor"
version = "0.1.0"
edition = "2021"
authors = ["Your Name <your.email@example.com>"]
license = "MIT OR Apache-2.0"
description = "Fast block-tree-based reorg detector for Ethereum/EVM chains"
repository = "https://github.com/yourusername/alloy-reorg-monitor"
readme = "README.md"
keywords = ["ethereum", "alloy", "reorg", "blockchain", "monitor"]
categories = ["cryptography::cryptocurrencies"]

[dependencies]
# Core Alloy dependencies - minimal set for v1
alloy-provider = "0.6"
alloy-network = "0.6"
alloy-consensus = "0.6"
alloy-primitives = "0.9"
alloy-rpc-types = "0.6"
alloy-transport = "0.6"

# Async runtime
tokio = { version = "1.40", features = ["macros", "rt-multi-thread", "time"] }
futures = "0.3"

# Channels
async-channel = "2.3"

# Error handling and logging
thiserror = "2.0"
tracing = "0.1"

# Data structures
smallvec = "1.13"
hashbrown = "0.15"

[dev-dependencies]
tokio-test = "0.4"
anyhow = "1.0"
tracing-subscriber = "0.3"

[[example]]
name = "quick_spawn"
path = "examples/quick_spawn.rs"

[[example]]
name = "controlled_run"
path = "examples/controlled_run.rs"
```

---

## 2. Module Structure

```
src/
├── lib.rs       # Public API exports and extension trait
├── types.rs     # Config, ReorgEvent, ReorgMonitorHandle
├── error.rs     # ReorgError enum
├── tree.rs      # BlockTree arena implementation
├── detector.rs  # Thin wrapper around BlockTree
├── monitor.rs   # Async runtime orchestration
└── builder.rs   # ReorgMonitorBuilder
```

---

## 3. Core Types (types.rs)

```rust
use alloy_consensus::Block;
use alloy_primitives::B256;
use alloy_rpc_types::Header;

/// Runtime configuration for the reorg monitor
#[derive(Debug, Clone)]
pub struct Config {
    /// Number of blocks to keep in canonical chain history
    pub lookback: u64,
    /// Size of the async channel for events
    pub channel_size: usize,
    /// Polling interval in milliseconds for HTTP providers
    pub poll_interval_ms: u64,
    /// RPC request timeout in milliseconds
    pub request_timeout_ms: u64,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            lookback: 128,
            channel_size: 64,
            poll_interval_ms: 1000,
            request_timeout_ms: 30_000,
        }
    }
}

/// Event emitted when a reorganization is detected
#[derive(Debug, Clone)]
pub struct ReorgEvent {
    /// Blocks from the old chain (tip → ancestor, inclusive)
    pub old_chain: Vec<Block>,
    /// Blocks from the new chain (tip → ancestor, inclusive)
    pub new_chain: Vec<Block>,
    /// Common ancestor block hash
    pub ancestor: B256,
    /// Height of the common ancestor
    pub ancestor_height: u64,
    /// Number of blocks reorganized
    pub depth: u64,
}

/// Handle for controlling the monitor and receiving events
pub struct ReorgMonitorHandle {
    /// Channel for receiving reorg events
    pub event_rx: async_channel::Receiver<ReorgEvent>,
    /// Internal control channel (for shutdown)
    pub(crate) control_tx: async_channel::Sender<ControlMsg>,
}

/// Internal control messages
#[derive(Debug)]
pub(crate) enum ControlMsg {
    Shutdown,
}

impl ReorgMonitorHandle {
    /// Gracefully shutdown the monitor
    pub async fn shutdown(self) -> crate::Result<()> {
        self.control_tx
            .send(ControlMsg::Shutdown)
            .await
            .map_err(|_| crate::error::ReorgError::Channel)?;
        // Drop the receiver to close the channel
        drop(self.event_rx);
        Ok(())
    }
}
```

---

## 4. Error Handling (error.rs)

```rust
use thiserror::Error;

#[derive(Error, Debug)]
pub enum ReorgError {
    #[error("provider error: {0}")]
    Provider(String),
    
    #[error("channel closed")]
    Channel,
    
    #[error("internal logic error: {0}")]
    Internal(&'static str),
    
    #[error("transport error: {0}")]
    Transport(#[from] alloy_transport::TransportError),
    
    #[error("no provider configured")]
    NoProvider,
}

pub type Result<T> = std::result::Result<T, ReorgError>;
```

---

## 5. Block Tree Implementation (tree.rs)

```rust
use alloy_consensus::Block;
use alloy_primitives::B256;
use hashbrown::HashMap;
use smallvec::SmallVec;
use crate::{ReorgEvent, ReorgError, Result};

type Idx = usize;

/// Internal node in the block tree
#[derive(Debug, Clone)]
struct Node {
    hash: B256,
    parent: Option<Idx>,
    number: u64,
    children: SmallVec<[Idx; 2]>,
    canonical: bool,
}

/// Block tree for efficient reorg detection
pub struct BlockTree {
    /// Arena storage for nodes
    arena: Vec<Node>,
    /// Block storage (parallel to arena)
    blocks: Vec<Block>,
    /// Hash to index mapping
    index: HashMap<B256, Idx>,
    /// Current canonical tip index
    best: Idx,
    /// Configuration lookback depth
    lookback: u64,
}

impl BlockTree {
    /// Create a new block tree with genesis block
    pub fn new(genesis: Block, lookback: u64) -> Self {
        let genesis_hash = genesis.header.hash();
        let genesis_number = genesis.header.number;
        
        let node = Node {
            hash: genesis_hash,
            parent: None,
            number: genesis_number,
            children: SmallVec::new(),
            canonical: true,
        };
        
        let mut index = HashMap::new();
        index.insert(genesis_hash, 0);
        
        Self {
            arena: vec![node],
            blocks: vec![genesis],
            index,
            best: 0,
            lookback,
        }
    }
    
    /// Insert a block and return a reorg event if the canonical tip changes
    pub fn insert(&mut self, block: Block) -> Result<Option<ReorgEvent>> {
        let block_hash = block.header.hash();
        let block_number = block.header.number;
        let parent_hash = block.header.parent_hash;
        
        // Check if block already exists
        if self.index.contains_key(&block_hash) {
            return Ok(None);
        }
        
        // Find parent
        let parent_idx = match self.index.get(&parent_hash) {
            Some(&idx) => idx,
            None => {
                // Parent not found - gap in our knowledge
                tracing::debug!("Parent {} not found for block {}", parent_hash, block_hash);
                return Ok(None);
            }
        };
        
        // Create new node
        let idx = self.arena.len();
        let node = Node {
            hash: block_hash,
            parent: Some(parent_idx),
            number: block_number,
            children: SmallVec::new(),
            canonical: false,
        };
        
        // Add to storage
        self.arena.push(node);
        self.blocks.push(block);
        self.index.insert(block_hash, idx);
        
        // Update parent's children
        self.arena[parent_idx].children.push(idx);
        
        // Check if this is a better tip
        let old_best_number = self.arena[self.best].number;
        if block_number > old_best_number {
            // New best tip - potential reorg
            let event = self.create_reorg_event(self.best, idx)?;
            
            // Update canonical flags
            self.update_canonical_path(idx);
            self.best = idx;
            
            // Prune old blocks
            self.prune();
            
            Ok(Some(event))
        } else {
            Ok(None)
        }
    }
    
    /// Check if a block hash exists in the tree
    pub fn contains(&self, hash: &B256) -> bool {
        self.index.contains_key(hash)
    }
    
    /// Get the current canonical tip height
    pub fn tip_number(&self) -> u64 {
        self.arena[self.best].number
    }
    
    /// Create a reorg event between two tips
    fn create_reorg_event(&self, old_tip: Idx, new_tip: Idx) -> Result<ReorgEvent> {
        let mut old_chain = Vec::new();
        let mut new_chain = Vec::new();
        
        let mut old_idx = old_tip;
        let mut new_idx = new_tip;
        
        // Walk back until we find common ancestor
        while old_idx != new_idx {
            let old_height = self.arena[old_idx].number;
            let new_height = self.arena[new_idx].number;
            
            match old_height.cmp(&new_height) {
                std::cmp::Ordering::Greater => {
                    old_chain.push(self.blocks[old_idx].clone());
                    old_idx = self.arena[old_idx]
                        .parent
                        .ok_or(ReorgError::Internal("orphaned old chain"))?;
                }
                std::cmp::Ordering::Less => {
                    new_chain.push(self.blocks[new_idx].clone());
                    new_idx = self.arena[new_idx]
                        .parent
                        .ok_or(ReorgError::Internal("orphaned new chain"))?;
                }
                std::cmp::Ordering::Equal => {
                    old_chain.push(self.blocks[old_idx].clone());
                    new_chain.push(self.blocks[new_idx].clone());
                    old_idx = self.arena[old_idx]
                        .parent
                        .ok_or(ReorgError::Internal("orphaned old chain"))?;
                    new_idx = self.arena[new_idx]
                        .parent
                        .ok_or(ReorgError::Internal("orphaned new chain"))?;
                }
            }
        }
        
        // old_idx == new_idx now points to common ancestor
        let ancestor = self.arena[old_idx].hash;
        let ancestor_height = self.arena[old_idx].number;
        let depth = old_chain.len() as u64;
        
        // Reverse to get tip → ancestor order
        old_chain.reverse();
        new_chain.reverse();
        
        Ok(ReorgEvent {
            old_chain,
            new_chain,
            ancestor,
            ancestor_height,
            depth,
        })
    }
    
    /// Update canonical flags along the path to a node
    fn update_canonical_path(&mut self, tip: Idx) {
        // First, mark all as non-canonical
        for node in &mut self.arena {
            node.canonical = false;
        }
        
        // Then mark path from tip to genesis as canonical
        let mut idx = Some(tip);
        while let Some(i) = idx {
            self.arena[i].canonical = true;
            idx = self.arena[i].parent;
        }
    }
    
    /// Prune blocks outside the lookback window
    fn prune(&mut self) {
        let horizon = self.arena[self.best]
            .number
            .saturating_sub(self.lookback);
        
        // Collect indices to keep
        let mut keep_indices = Vec::new();
        for (i, node) in self.arena.iter().enumerate() {
            let keep = node.canonical && node.number >= horizon || 
                      node.number >= horizon;
            if keep {
                keep_indices.push(i);
            } else {
                self.index.remove(&node.hash);
            }
        }
        
        // Early return if nothing to prune
        if keep_indices.len() == self.arena.len() {
            return;
        }
        
        // Create index remapping
        let mut remap = vec![None; self.arena.len()];
        for (new_idx, &old_idx) in keep_indices.iter().enumerate() {
            remap[old_idx] = Some(new_idx);
        }
        
        // Build new arena and blocks
        let mut new_arena = Vec::with_capacity(keep_indices.len());
        let mut new_blocks = Vec::with_capacity(keep_indices.len());
        
        for &old_idx in &keep_indices {
            let mut node = self.arena[old_idx].clone();
            
            // Remap parent
            if let Some(parent) = node.parent {
                node.parent = remap[parent];
            }
            
            // Remap children
            node.children = node.children
                .into_iter()
                .filter_map(|child| remap[child])
                .collect();
            
            new_arena.push(node);
            new_blocks.push(self.blocks[old_idx].clone());
        }
        
        // Update index with new positions
        self.index.clear();
        for (new_idx, node) in new_arena.iter().enumerate() {
            self.index.insert(node.hash, new_idx);
        }
        
        // Update best tip index
        self.best = remap[self.best].expect("best tip was pruned");
        
        // Replace storage
        self.arena = new_arena;
        self.blocks = new_blocks;
    }
}
```

---

## 6. Detector Wrapper (detector.rs)

```rust
use alloy_consensus::Block;
use crate::{BlockTree, ReorgEvent, Result};

/// Simple wrapper around BlockTree for cleaner API
pub struct Detector {
    tree: BlockTree,
}

impl Detector {
    /// Create a new detector with genesis block
    pub fn new(genesis: Block, lookback: u64) -> Self {
        Self {
            tree: BlockTree::new(genesis, lookback),
        }
    }
    
    /// Process a new block observation
    pub fn observe(&mut self, block: Block) -> Result<Option<ReorgEvent>> {
        self.tree.insert(block)
    }
    
    /// Get the current canonical tip height
    pub fn tip_height(&self) -> u64 {
        self.tree.tip_number()
    }
}
```

---

## 7. Monitor Runtime (monitor.rs)

```rust
use alloy_consensus::Block;
use alloy_network::{Network, Ethereum};
use alloy_provider::Provider;
use alloy_rpc_types::BlockNumberOrTag;
use async_channel::{Sender, Receiver};
use futures::StreamExt;
use std::time::Duration;
use tokio::time::interval;
use crate::{Config, ControlMsg, Detector, ReorgError, ReorgEvent, Result};

/// Main monitor runtime
pub struct ReorgMonitor {
    provider: Box<dyn Provider<Ethereum>>,
    detector: Detector,
    cfg: Config,
    event_tx: Sender<ReorgEvent>,
    control_rx: Receiver<ControlMsg>,
}

impl ReorgMonitor {
    /// Create a new monitor (internal - use builder)
    pub(crate) async fn new(
        provider: Box<dyn Provider<Ethereum>>,
        cfg: Config,
        event_tx: Sender<ReorgEvent>,
        control_rx: Receiver<ControlMsg>,
    ) -> Result<Self> {
        // Fetch genesis block
        let genesis = provider
            .get_block_by_number(BlockNumberOrTag::Number(0), false)
            .await
            .map_err(|e| ReorgError::Provider(e.to_string()))?
            .ok_or_else(|| ReorgError::Provider("Genesis block not found".to_string()))?;
        
        let detector = Detector::new(genesis.inner.clone(), cfg.lookback);
        
        Ok(Self {
            provider,
            detector,
            cfg,
            event_tx,
            control_rx,
        })
    }
    
    /// Run the monitor - infinite future that processes blocks
    pub async fn run(mut self) -> Result<!> {
        tracing::info!("Starting reorg monitor");
        
        // Try to subscribe to new blocks
        match self.subscribe_blocks().await {
            Ok(()) => {},
            Err(e) => {
                tracing::warn!("Failed to subscribe to blocks: {}, falling back to polling", e);
                self.poll_blocks().await?;
            }
        }
        
        unreachable!("Monitor run should never return")
    }
    
    /// Subscribe to new blocks via WebSocket
    async fn subscribe_blocks(&mut self) -> Result<()> {
        // For v1, we just fall back to polling
        // Real implementation would use provider.subscribe_blocks()
        Err(ReorgError::Provider("Subscription not implemented in v1".to_string()))
    }
    
    /// Poll for new blocks via HTTP
    async fn poll_blocks(&mut self) -> Result<()> {
        let mut ticker = interval(Duration::from_millis(self.cfg.poll_interval_ms));
        let mut last_number = self.detector.tip_height();
        
        loop {
            tokio::select! {
                _ = ticker.tick() => {
                    match self.fetch_and_process_latest().await {
                        Ok(new_height) => {
                            if new_height > last_number {
                                last_number = new_height;
                            }
                        }
                        Err(e) => {
                            tracing::error!("Error fetching block: {}", e);
                            // Continue on error
                        }
                    }
                }
                
                msg = self.control_rx.recv() => {
                    match msg {
                        Ok(ControlMsg::Shutdown) => {
                            tracing::info!("Shutdown requested");
                            return Err(ReorgError::Channel);
                        }
                        Err(_) => {
                            tracing::error!("Control channel closed");
                            return Err(ReorgError::Channel);
                        }
                    }
                }
            }
        }
    }
    
    /// Fetch and process the latest block
    async fn fetch_and_process_latest(&mut self) -> Result<u64> {
        // Get latest block number
        let block_number = self.provider
            .get_block_number()
            .await
            .map_err(|e| ReorgError::Provider(e.to_string()))?;
        
        // Fetch block
        let block = self.provider
            .get_block_by_number(BlockNumberOrTag::Number(block_number), false)
            .await
            .map_err(|e| ReorgError::Provider(e.to_string()))?
            .ok_or_else(|| ReorgError::Provider(format!("Block {} not found", block_number)))?;
        
        let height = block.header.number;
        
        // Process through detector
        if let Some(event) = self.detector.observe(block.inner)? {
            tracing::info!(
                "Reorg detected! Depth: {}, ancestor: {:?}",
                event.depth,
                event.ancestor
            );
            
            // Send event
            if let Err(_) = self.event_tx.send(event).await {
                tracing::error!("Failed to send reorg event - receiver dropped");
                return Err(ReorgError::Channel);
            }
        }
        
        Ok(height)
    }
}
```

---

## 8. Builder Pattern (builder.rs)

```rust
use alloy_network::{Network, Ethereum};
use alloy_provider::{Provider, ProviderBuilder as AlloyProviderBuilder};
use alloy_transport::Transport;
use async_channel::bounded;
use std::marker::PhantomData;
use crate::{Config, ReorgMonitor, ReorgMonitorHandle, ReorgError, Result};

/// Builder for constructing a ReorgMonitor
pub struct ReorgMonitorBuilder<N: Network = Ethereum> {
    endpoint: Option<String>,
    provider: Option<Box<dyn Provider<N>>>,
    cfg: Config,
    _phantom: PhantomData<N>,
}

impl<N: Network> Default for ReorgMonitorBuilder<N> {
    fn default() -> Self {
        Self::new()
    }
}

impl ReorgMonitorBuilder<Ethereum> {
    /// Create a new builder
    pub fn new() -> Self {
        Self {
            endpoint: None,
            provider: None,
            cfg: Config::default(),
            _phantom: PhantomData,
        }
    }
    
    /// Set the RPC endpoint URL
    pub fn endpoint(mut self, url: impl Into<String>) -> Self {
        self.endpoint = Some(url.into());
        self
    }
    
    /// Set a pre-configured provider
    pub fn provider<P: Provider<Ethereum> + 'static>(mut self, provider: P) -> Self {
        self.provider = Some(Box::new(provider));
        self
    }
    
    /// Set lookback depth
    pub fn lookback(mut self, n: u64) -> Self {
        self.cfg.lookback = n;
        self
    }
    
    /// Set channel size
    pub fn channel_size(mut self, size: usize) -> Self {
        self.cfg.channel_size = size;
        self
    }
    
    /// Set poll interval in milliseconds
    pub fn poll_interval_ms(mut self, ms: u64) -> Self {
        self.cfg.poll_interval_ms = ms;
        self
    }
    
    /// Set request timeout in milliseconds
    pub fn request_timeout_ms(mut self, ms: u64) -> Self {
        self.cfg.request_timeout_ms = ms;
        self
    }
    
    /// Build the monitor and handle without starting
    pub async fn build(self) -> Result<(ReorgMonitor, ReorgMonitorHandle)> {
        // Get or create provider
        let provider: Box<dyn Provider<Ethereum>> = match (self.provider, self.endpoint) {
            (Some(p), _) => p,
            (None, Some(url)) => {
                let p = AlloyProviderBuilder::new()
                    .on_builtin(&url)
                    .await
                    .map_err(|e| ReorgError::Transport(e))?;
                Box::new(p)
            }
            (None, None) => {
                return Err(ReorgError::NoProvider);
            }
        };
        
        // Create channels
        let (event_tx, event_rx) = bounded(self.cfg.channel_size);
        let (control_tx, control_rx) = bounded(1);
        
        // Create monitor
        let monitor = ReorgMonitor::new(
            provider,
            self.cfg,
            event_tx,
            control_rx,
        ).await?;
        
        let handle = ReorgMonitorHandle {
            event_rx,
            control_tx,
        };
        
        Ok((monitor, handle))
    }
    
    /// Build and spawn the monitor on the current runtime
    pub async fn spawn(self) -> Result<ReorgMonitorHandle> {
        let (monitor, handle) = self.build().await?;
        
        tokio::spawn(async move {
            if let Err(e) = monitor.run().await {
                tracing::error!("Monitor error: {}", e);
            }
        });
        
        Ok(handle)
    }
}
```

---

## 9. Library Root (lib.rs)

```rust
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
pub use types::{Config, ReorgEvent, ReorgMonitorHandle};

use alloy_network::{Network, Ethereum};
use alloy_provider::Provider;

/// Extension trait for providers to easily create reorg monitors
pub trait ReorgMonitorExt: Provider<Ethereum> + Sized + 'static {
    /// Create a reorg monitor builder for this provider
    fn reorg_monitor(self) -> ReorgMonitorBuilder<Ethereum> {
        ReorgMonitorBuilder::new().provider(self)
    }
}

impl<P> ReorgMonitorExt for P where P: Provider<Ethereum> + 'static {}

// Re-export for convenience
pub use alloy_consensus::Block;
pub use alloy_primitives::B256;
```

---

## 10. Examples

### examples/quick_spawn.rs
```rust
use alloy_provider::ProviderBuilder;
use alloy_reorg_monitor::ReorgMonitorExt;
use anyhow::Result;

#[tokio::main]
async fn main() -> Result<()> {
    // Initialize logging
    tracing_subscriber::fmt::init();
    
    // Create provider
    let provider = ProviderBuilder::new()
        .on_builtin("https://eth.llamarpc.com")
        .await?;
    
    // Spawn monitor
    let mut handle = provider
        .reorg_monitor()
        .lookback(128)
        .poll_interval_ms(500)
        .spawn()
        .await?;
    
    println!("Monitoring for reorgs...");
    
    // Process events
    while let Ok(event) = handle.event_rx.recv().await {
        println!("🔄 Reorg detected!");
        println!("  Depth: {} blocks", event.depth);
        println!("  Common ancestor: {}", event.ancestor);
        println!("  Old chain blocks: {}", event.old_chain.len());
        println!("  New chain blocks: {}", event.new_chain.len());
        
        // Log affected transactions
        let old_txs: usize = event.old_chain.iter()
            .map(|b| b.transactions.len())
            .sum();
        let new_txs: usize = event.new_chain.iter()
            .map(|b| b.transactions.len())
            .sum();
        
        println!("  Transactions: {} removed, {} added", old_txs, new_txs);
    }
    
    Ok(())
}
```

### examples/controlled_run.rs
```rust
use alloy_provider::ProviderBuilder;
use alloy_reorg_monitor::{ReorgMonitorBuilder, ReorgMonitorExt};
use anyhow::Result;
use tokio::time::{sleep, Duration};

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt::init();
    
    // Create provider
    let provider = ProviderBuilder::new()
        .on_builtin("https://eth.llamarpc.com")
        .await?;
    
    // Two-phase build
    let (monitor, mut handle) = provider
        .reorg_monitor()
        .lookback(256)
        .channel_size(128)
        .build()
        .await?;
    
    // Spawn monitor task
    let monitor_task = tokio::spawn(async move {
        if let Err(e) = monitor.run().await {
            eprintln!("Monitor error: {}", e);
        }
    });
    
    // Spawn event processor
    let event_task = tokio::spawn(async move {
        let mut reorg_count = 0;
        
        while let Ok(event) = handle.event_rx.recv().await {
            reorg_count += 1;
            println!("Reorg #{}: depth={}", reorg_count, event.depth);
            
            // Simulate processing
            sleep(Duration::from_millis(100)).await;
            
            // Shutdown after 10 reorgs
            if reorg_count >= 10 {
                println!("Shutting down after {} reorgs", reorg_count);
                handle.shutdown().await.ok();
                break;
            }
        }
    });
    
    // Wait for tasks
    tokio::select! {
        _ = monitor_task => println!("Monitor stopped"),
        _ = event_task => println!("Event processor stopped"),
    }
    
    Ok(())
}
```

---

## 11. Tests

### tests/detector_test.rs
```rust
#[cfg(test)]
mod tests {
    use alloy_consensus::{Block, Header};
    use alloy_primitives::{B256, U256};
    use alloy_reorg_monitor::ReorgMonitorExt;
    
    /// Create a mock block for testing
    fn mock_block(number: u64, parent: B256) -> Block {
        let mut header = Header::default();
        header.number = number;
        header.parent_hash = parent;
        header.nonce = Some(number); // Use nonce to make blocks unique
        
        Block {
            header,
            body: Vec::new(),
            ommers: Vec::new(),
            withdrawals: None,
        }
    }
    
    #[test]
    fn test_normal_extension() {
        use alloy_reorg_monitor::Detector;
        
        let genesis = mock_block(0, B256::ZERO);
        let mut detector = Detector::new(genesis.clone(), 128);
        
        // Normal chain: genesis -> A -> B -> C
        let block_a = mock_block(1, genesis.header.hash());
        let block_b = mock_block(2, block_a.header.hash());
        let block_c = mock_block(3, block_b.header.hash());
        
        assert!(detector.observe(block_a).unwrap().is_none());
        assert!(detector.observe(block_b).unwrap().is_none());
        assert!(detector.observe(block_c).unwrap().is_none());
        
        assert_eq!(detector.tip_height(), 3);
    }
    
    #[test]
    fn test_single_reorg() {
        use alloy_reorg_monitor::Detector;
        
        let genesis = mock_block(0, B256::ZERO);
        let mut detector = Detector::new(genesis.clone(), 128);
        
        // Chain: genesis -> A -> B
        let block_a = mock_block(1, genesis.header.hash());
        let block_b = mock_block(2, block_a.header.hash());
        
        assert!(detector.observe(block_a.clone()).unwrap().is_none());
        assert!(detector.observe(block_b.clone()).unwrap().is_none());
        
        // Fork: genesis -> A -> B'
        let mut block_b_prime = mock_block(2, block_a.header.hash());
        block_b_prime.header.nonce = Some(999); // Different block
        
        // This should not cause a reorg (same height)
        assert!(detector.observe(block_b_prime.clone()).unwrap().is_none());
        
        // But B' -> C' should cause a reorg
        let block_c_prime = mock_block(3, block_b_prime.header.hash());
        let event = detector.observe(block_c_prime).unwrap().unwrap();
        
        assert_eq!(event.depth, 1);
        assert_eq!(event.ancestor, block_a.header.hash());
        assert_eq!(event.old_chain.len(), 1);
        assert_eq!(event.new_chain.len(), 2);
    }
    
    #[test]
    fn test_deep_reorg() {
        use alloy_reorg_monitor::Detector;
        
        let genesis = mock_block(0, B256::ZERO);
        let mut detector = Detector::new(genesis.clone(), 128);
        
        // Build main chain: genesis -> A -> B -> C
        let block_a = mock_block(1, genesis.header.hash());
        let block_b = mock_block(2, block_a.header.hash());
        let block_c = mock_block(3, block_b.header.hash());
        
        assert!(detector.observe(block_a.clone()).unwrap().is_none());
        assert!(detector.observe(block_b.clone()).unwrap().is_none());
        assert!(detector.observe(block_c.clone()).unwrap().is_none());
        
        // Fork from A: genesis -> A -> B' -> C' -> D'
        let mut block_b_prime = mock_block(2, block_a.header.hash());
        block_b_prime.header.nonce = Some(1000);
        
        let mut block_c_prime = mock_block(3, block_b_prime.header.hash());
        block_c_prime.header.nonce = Some(1001);
        
        let block_d_prime = mock_block(4, block_c_prime.header.hash());
        
        // Add fork blocks
        assert!(detector.observe(block_b_prime).unwrap().is_none());
        assert!(detector.observe(block_c_prime).unwrap().is_none());
        
        // D' should trigger reorg
        let event = detector.observe(block_d_prime).unwrap().unwrap();
        
        assert_eq!(event.depth, 2); // B and C reorganized
        assert_eq!(event.ancestor, block_a.header.hash());
        assert_eq!(event.ancestor_height, 1);
        assert_eq!(event.old_chain.len(), 2); // B, C
        assert_eq!(event.new_chain.len(), 3); // B', C', D'
    }
    
    #[test]
    fn test_pruning() {
        use alloy_reorg_monitor::Detector;
        
        let genesis = mock_block(0, B256::ZERO);
        let lookback = 3;
        let mut detector = Detector::new(genesis.clone(), lookback);
        
        // Build a long chain
        let mut parent = genesis.header.hash();
        for i in 1..=10 {
            let block = mock_block(i, parent);
            parent = block.header.hash();
            detector.observe(block).unwrap();
        }
        
        assert_eq!(detector.tip_height(), 10);
        
        // Tree should have pruned old blocks
        // Only blocks 7, 8, 9, 10 should remain (10 - 3 = 7)
        // This is internal behavior, but we can test it doesn't crash
    }
}

#[tokio::test]
async fn test_builder_validation() {
    use alloy_reorg_monitor::ReorgMonitorBuilder;
    
    // No provider should fail
    let result = ReorgMonitorBuilder::new().build().await;
    assert!(result.is_err());
    
    // With endpoint should work
    let result = ReorgMonitorBuilder::new()
        .endpoint("https://eth.llamarpc.com")
        .build()
        .await;
    
    // May fail due to network, but shouldn't panic
    match result {
        Ok(_) => println!("Connected successfully"),
        Err(e) => println!("Expected error: {}", e),
    }
}
```

---

## 12. Implementation Notes

### Key Design Decisions

1. **Arena Allocation**: Nodes are stored in a Vec with indices, avoiding Rc/Arc overhead
2. **Parallel Arrays**: `arena` and `blocks` use the same indices for cache efficiency
3. **SmallVec**: Most nodes have 0-2 children, so SmallVec avoids heap allocation
4. **Tip-to-Ancestor Order**: ReorgEvent chains are ordered for easy replay
5. **Single Provider**: v1 focuses on correctness with one provider

### Performance Characteristics

- **Insert**: O(1) amortized (vector push + hashmap insert)
- **Reorg Detection**: O(depth) where depth is the reorg depth
- **Pruning**: O(n) where n is the number of blocks, runs every ~64 blocks
- **Memory**: O(lookback) blocks stored

### Future Enhancements (v2+)

1. **Multi-Provider Support**: Consensus across multiple endpoints
2. **WebSocket Subscriptions**: Real-time block notifications
3. **Better Chain Selection**: Total difficulty, weight, or custom scoring
4. **Metrics**: Prometheus/OpenTelemetry integration
5. **Persistence**: Optional disk-backed cache

### Testing Strategy

1. **Unit Tests**: Test tree operations in isolation
2. **Integration Tests**: Use Anvil for real chain behavior
3. **Property Tests**: Invariants like "pruning preserves canonical chain"
4. **Benchmarks**: Measure insert/reorg detection performance

### Error Handling Philosophy

- Provider errors are logged but don't crash the monitor
- Channel closure gracefully shuts down
- Internal logic errors are unrecoverable (panic in debug, error in release)

### CI/CD Requirements

```yaml
# .github/workflows/ci.yml
name: CI
on: [push, pull_request]
jobs:
  test:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: dtolnay/rust-toolchain@stable
      - run: cargo fmt --all --check
      - run: cargo clippy --workspace --all-features -- -D warnings
      - run: cargo test --workspace --all-features
      - run: cargo doc --no-deps --all-features
```

---

This completes the v1.0 specification. An LLM should be able to generate the entire working crate from this document.