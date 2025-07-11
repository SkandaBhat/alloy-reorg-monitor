# Alloy Reorg Monitor - Complete Implementation Specification

## Table of Contents
1. [Overview](#overview)
2. [Project Structure](#project-structure)
3. [Dependencies and Cargo Configuration](#dependencies-and-cargo-configuration)
4. [Core Types and Data Structures](#core-types-and-data-structures)
5. [Implementation Details](#implementation-details)
6. [API Design](#api-design)
7. [Algorithms](#algorithms)
8. [Error Handling](#error-handling)
9. [Testing Strategy](#testing-strategy)
10. [Performance Considerations](#performance-considerations)
11. [Examples](#examples)
12. [Edge Cases and Considerations](#edge-cases-and-considerations)

## Overview

The Alloy Reorg Monitor is a standalone Rust crate that provides real-time detection of blockchain reorganizations (reorgs) on Ethereum and EVM-compatible chains. It integrates seamlessly with the Alloy provider ecosystem while maintaining independence as a separate crate.

### Key Features
- Multi-provider support for redundancy and consensus
- Configurable reorg detection depth
- Event-driven architecture with async/await
- Efficient block caching with minimal memory footprint
- Graceful error handling and recovery
- Support for HTTP, WebSocket, and IPC connections

## Project Structure

```
alloy-reorg-monitor/
├── Cargo.toml
├── README.md
├── LICENSE-MIT
├── LICENSE-APACHE
├── src/
│   ├── lib.rs              # Public API exports and crate documentation
│   ├── monitor.rs          # Core ReorgMonitor implementation
│   ├── types.rs            # Public types (ReorgEvent, Config, etc.)
│   ├── builder.rs          # ReorgMonitorBuilder implementation
│   ├── error.rs            # Error types and implementations
│   ├── cache.rs            # Block cache implementation
│   ├── detector.rs         # Reorg detection algorithms
│   └── provider_pool.rs    # Multi-provider management
├── examples/
│   ├── basic.rs            # Simple single-provider example
│   ├── multi_endpoint.rs   # Multi-endpoint redundancy example
│   └── advanced.rs         # Advanced configuration example
├── tests/
│   ├── unit/
│   │   ├── cache_test.rs
│   │   ├── detector_test.rs
│   │   └── builder_test.rs
│   └── integration/
│       ├── single_provider_test.rs
│       ├── multi_provider_test.rs
│       └── reorg_scenarios_test.rs
└── benches/
    └── detection_bench.rs
```

## Dependencies and Cargo Configuration

### Cargo.toml
```toml
[package]
name = "alloy-reorg-monitor"
version = "0.1.0"
edition = "2021"
authors = ["Your Name <your.email@example.com>"]
license = "MIT OR Apache-2.0"
description = "Real-time blockchain reorganization detection for Ethereum"
repository = "https://github.com/yourusername/alloy-reorg-monitor"
keywords = ["ethereum", "blockchain", "reorg", "monitoring", "alloy"]
categories = ["cryptography::cryptocurrencies", "asynchronous"]

[dependencies]
# Core Alloy dependencies
alloy = { version = "1.0", default-features = false, features = ["provider", "consensus", "network", "transport"] }
alloy-provider = { version = "1.0" }
alloy-rpc-types = { version = "1.0" }
alloy-primitives = { version = "1.0" }
alloy-consensus = { version = "1.0" }
alloy-network = { version = "1.0" }
alloy-transport = { version = "1.0" }

# Async runtime
tokio = { version = "1.40", features = ["full"] }
futures = "0.3"

# Channels and synchronization
tokio-stream = { version = "0.1", features = ["sync"] }
async-channel = "2.3"

# Error handling and logging
thiserror = "2.0"
tracing = "0.1"
tracing-subscriber = { version = "0.3", optional = true }

# Data structures
lru = "0.12"
parking_lot = "0.12"

# Serialization (optional)
serde = { version = "1.0", features = ["derive"], optional = true }
serde_json = { version = "1.0", optional = true }

[dev-dependencies]
alloy-node-bindings = { version = "1.0", features = ["anvil"] }
tokio-test = "0.4"
criterion = { version = "0.5", features = ["async_tokio"] }
proptest = "1.5"
wiremock = "0.6"

[features]
default = ["std"]
std = ["alloy/std"]
serde = ["dep:serde", "dep:serde_json", "alloy/serde"]
test-utils = ["dep:tracing-subscriber"]

[[bench]]
name = "detection_bench"
harness = false
```

## Core Types and Data Structures

### src/types.rs
```rust
use alloy_consensus::Block;
use alloy_primitives::{BlockHash, B256};
use std::time::{Duration, Instant};

/// Event emitted when a reorganization is detected
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct ReorgEvent {
    /// Blocks that were part of the old chain (ordered from oldest to newest)
    pub old_chain: Vec<Block>,
    
    /// Blocks that are part of the new canonical chain (ordered from oldest to newest)
    pub new_chain: Vec<Block>,
    
    /// The common ancestor block hash where the fork occurred
    pub common_ancestor: BlockHash,
    
    /// The height of the common ancestor block
    pub common_ancestor_height: u64,
    
    /// How many blocks deep the reorganization was
    pub fork_depth: u64,
    
    /// When the reorg was detected
    pub detected_at: Instant,
    
    /// The current chain height when the reorg was detected
    pub detected_at_block: u64,
    
    /// Which provider detected the reorg (index in provider list)
    pub detected_by_provider: usize,
    
    /// Optional metadata
    pub metadata: ReorgMetadata,
}

/// Additional metadata about the reorganization
#[derive(Debug, Clone, PartialEq, Eq, Default)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct ReorgMetadata {
    /// Total difficulty change (if available)
    pub total_difficulty_delta: Option<i128>,
    
    /// Number of transactions affected
    pub transactions_affected: usize,
    
    /// Time taken to detect the reorg
    pub detection_latency: Duration,
    
    /// Whether this was detected by consensus among multiple providers
    pub consensus_detection: bool,
    
    /// Custom fields for extensibility
    #[cfg_attr(feature = "serde", serde(flatten))]
    pub custom: std::collections::HashMap<String, String>,
}

/// Configuration for the reorg monitor
#[derive(Debug, Clone)]
pub struct ReorgMonitorConfig {
    /// How many blocks to keep in the cache (default: 128)
    pub lookback_depth: u64,
    
    /// How many confirmations to wait before considering a block final (default: 0)
    pub confirmation_delay: u64,
    
    /// Size of the event channel (default: 64)
    pub channel_size: usize,
    
    /// How often to poll for new blocks (for HTTP providers) (default: 1 second)
    pub poll_interval: Duration,
    
    /// Timeout for RPC requests (default: 30 seconds)
    pub request_timeout: Duration,
    
    /// Strategy for handling multiple providers
    pub provider_strategy: ProviderStrategy,
    
    /// Whether to validate block hashes match across providers
    pub validate_consensus: bool,
    
    /// Maximum memory usage for block cache in MB (default: 100)
    pub max_cache_memory_mb: usize,
    
    /// Whether to emit events for single-block reorgs (default: true)
    pub emit_single_block_reorgs: bool,
}

impl Default for ReorgMonitorConfig {
    fn default() -> Self {
        Self {
            lookback_depth: 128,
            confirmation_delay: 0,
            channel_size: 64,
            poll_interval: Duration::from_secs(1),
            request_timeout: Duration::from_secs(30),
            provider_strategy: ProviderStrategy::FirstAvailable,
            validate_consensus: false,
            max_cache_memory_mb: 100,
            emit_single_block_reorgs: true,
        }
    }
}

/// Strategy for handling multiple providers
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProviderStrategy {
    /// Use the first available provider, fallback to others on failure
    FirstAvailable,
    
    /// Require consensus among a majority of providers
    Consensus { min_agreement: usize },
    
    /// Use all providers and emit events from any
    All,
    
    /// Round-robin between providers
    RoundRobin,
}

/// Handle for controlling and receiving events from the monitor
pub struct ReorgMonitorHandle {
    /// Receiver for reorg events
    pub event_rx: async_channel::Receiver<ReorgEvent>,
    
    /// Sender for control messages
    pub(crate) control_tx: async_channel::Sender<ControlMessage>,
}

/// Control messages for the monitor
#[derive(Debug)]
pub(crate) enum ControlMessage {
    /// Stop the monitor
    Shutdown,
    
    /// Update configuration
    UpdateConfig(ReorgMonitorConfig),
    
    /// Force a reorg check
    ForceCheck,
    
    /// Get current status
    GetStatus(tokio::sync::oneshot::Sender<MonitorStatus>),
}

/// Current status of the monitor
#[derive(Debug, Clone)]
pub struct MonitorStatus {
    pub is_running: bool,
    pub providers_connected: usize,
    pub current_block_height: Option<u64>,
    pub blocks_in_cache: usize,
    pub reorgs_detected: usize,
    pub uptime: Duration,
}
```

### src/error.rs
```rust
use alloy_transport::TransportError;
use thiserror::Error;

#[derive(Error, Debug)]
pub enum ReorgMonitorError {
    #[error("No providers configured")]
    NoProviders,
    
    #[error("All providers failed to connect")]
    AllProvidersFailed,
    
    #[error("Transport error: {0}")]
    Transport(#[from] TransportError),
    
    #[error("Invalid configuration: {0}")]
    InvalidConfig(String),
    
    #[error("Channel closed")]
    ChannelClosed,
    
    #[error("Monitor already started")]
    AlreadyStarted,
    
    #[error("Cache overflow: maximum memory limit exceeded")]
    CacheOverflow,
    
    #[error("Block validation failed: {0}")]
    ValidationError(String),
    
    #[error("Consensus not reached among providers")]
    ConsensusFailure,
    
    #[error("Timeout waiting for block: {0}")]
    BlockTimeout(u64),
}

pub type Result<T> = std::result::Result<T, ReorgMonitorError>;
```

## Implementation Details

### src/cache.rs
```rust
use alloy_consensus::Block;
use alloy_primitives::{BlockHash, B256};
use lru::LruCache;
use parking_lot::RwLock;
use std::collections::VecDeque;
use std::num::NonZeroUsize;

/// Thread-safe block cache with memory management
pub(crate) struct BlockCache {
    /// LRU cache for quick block lookup by hash
    by_hash: RwLock<LruCache<B256, Block>>,
    
    /// Ordered list of blocks by height for sequential access
    by_height: RwLock<VecDeque<(u64, B256, Block)>>,
    
    /// Maximum number of blocks to store
    max_blocks: u64,
    
    /// Approximate memory usage tracking
    memory_usage_bytes: std::sync::atomic::AtomicUsize,
    
    /// Maximum memory usage in bytes
    max_memory_bytes: usize,
}

impl BlockCache {
    pub fn new(max_blocks: u64, max_memory_mb: usize) -> Self {
        let cache_size = NonZeroUsize::new(max_blocks as usize).unwrap_or(NonZeroUsize::new(128).unwrap());
        
        Self {
            by_hash: RwLock::new(LruCache::new(cache_size)),
            by_height: RwLock::new(VecDeque::with_capacity(max_blocks as usize)),
            max_blocks,
            memory_usage_bytes: std::sync::atomic::AtomicUsize::new(0),
            max_memory_bytes: max_memory_mb * 1024 * 1024,
        }
    }
    
    /// Insert a block into the cache
    pub fn insert(&self, height: u64, hash: B256, block: Block) -> Result<(), ReorgMonitorError> {
        // Estimate block size (this is approximate)
        let block_size = std::mem::size_of::<Block>() + 
                        block.transactions.len() * 256; // Rough estimate
        
        // Check memory limit
        let current_usage = self.memory_usage_bytes.load(std::sync::atomic::Ordering::Relaxed);
        if current_usage + block_size > self.max_memory_bytes {
            return Err(ReorgMonitorError::CacheOverflow);
        }
        
        // Insert into both caches
        {
            let mut by_hash = self.by_hash.write();
            by_hash.put(hash, block.clone());
        }
        
        {
            let mut by_height = self.by_height.write();
            
            // Remove old blocks if at capacity
            while by_height.len() >= self.max_blocks as usize {
                if let Some((_, old_hash, _)) = by_height.pop_front() {
                    self.by_hash.write().pop(&old_hash);
                }
            }
            
            by_height.push_back((height, hash, block));
        }
        
        self.memory_usage_bytes.fetch_add(block_size, std::sync::atomic::Ordering::Relaxed);
        Ok(())
    }
    
    /// Get a block by hash
    pub fn get_by_hash(&self, hash: &B256) -> Option<Block> {
        self.by_hash.write().get(hash).cloned()
    }
    
    /// Get a block by height
    pub fn get_by_height(&self, height: u64) -> Option<(B256, Block)> {
        let by_height = self.by_height.read();
        by_height.iter()
            .find(|(h, _, _)| *h == height)
            .map(|(_, hash, block)| (*hash, block.clone()))
    }
    
    /// Get the latest cached block
    pub fn get_latest(&self) -> Option<(u64, B256, Block)> {
        self.by_height.read().back().cloned()
    }
    
    /// Find common ancestor between current cache and a new block
    pub fn find_common_ancestor(&self, new_block: &Block) -> Option<(u64, B256)> {
        let by_height = self.by_height.read();
        
        // Walk backwards through cache to find parent
        for (height, hash, block) in by_height.iter().rev() {
            if block.hash() == new_block.parent_hash {
                return Some((*height, *hash));
            }
        }
        
        None
    }
    
    /// Get blocks in range (inclusive)
    pub fn get_range(&self, start_height: u64, end_height: u64) -> Vec<(u64, B256, Block)> {
        let by_height = self.by_height.read();
        by_height.iter()
            .filter(|(h, _, _)| *h >= start_height && *h <= end_height)
            .cloned()
            .collect()
    }
    
    /// Clear all cached blocks
    pub fn clear(&self) {
        self.by_hash.write().clear();
        self.by_height.write().clear();
        self.memory_usage_bytes.store(0, std::sync::atomic::Ordering::Relaxed);
    }
    
    /// Get current cache size
    pub fn len(&self) -> usize {
        self.by_height.read().len()
    }
}
```

### src/detector.rs
```rust
use crate::{BlockCache, ReorgEvent, ReorgMetadata};
use alloy_consensus::Block;
use alloy_primitives::B256;
use std::time::Instant;
use tracing::{debug, info, warn};

/// Core reorg detection logic
pub(crate) struct ReorgDetector {
    cache: BlockCache,
    lookback_depth: u64,
}

impl ReorgDetector {
    pub fn new(cache: BlockCache, lookback_depth: u64) -> Self {
        Self { cache, lookback_depth }
    }
    
    /// Process a new block and detect any reorganization
    pub fn process_new_block(
        &self,
        new_block: Block,
        provider_index: usize,
    ) -> Result<Option<ReorgEvent>, ReorgMonitorError> {
        let start_time = Instant::now();
        let new_block_height = new_block.header.number;
        let new_block_hash = new_block.hash();
        
        debug!(
            height = new_block_height,
            hash = ?new_block_hash,
            parent = ?new_block.header.parent_hash,
            "Processing new block"
        );
        
        // Check if this block's parent exists in our cache
        if let Some(parent_block) = self.cache.get_by_hash(&new_block.header.parent_hash) {
            // Normal case: block extends the chain
            self.cache.insert(new_block_height, new_block_hash, new_block)?;
            return Ok(None);
        }
        
        // Parent not found - potential reorg or gap in our knowledge
        if let Some((latest_height, latest_hash, latest_block)) = self.cache.get_latest() {
            if new_block_height <= latest_height {
                // This block is at or before our current tip - definite reorg
                info!(
                    new_height = new_block_height,
                    latest_height = latest_height,
                    "Reorganization detected!"
                );
                
                return self.detect_reorg_from_block(
                    new_block,
                    latest_height,
                    provider_index,
                    start_time,
                );
            } else if new_block_height == latest_height + 1 {
                // This should be the next block but parent doesn't match
                if new_block.header.parent_hash != latest_hash {
                    info!("Single block reorg detected");
                    return self.detect_reorg_from_block(
                        new_block,
                        latest_height,
                        provider_index,
                        start_time,
                    );
                }
            }
            // else: Gap in our knowledge, not necessarily a reorg
        }
        
        // Add the block to cache anyway
        self.cache.insert(new_block_height, new_block_hash, new_block)?;
        Ok(None)
    }
    
    /// Detect and construct a reorg event
    fn detect_reorg_from_block(
        &self,
        new_block: Block,
        latest_cached_height: u64,
        provider_index: usize,
        start_time: Instant,
    ) -> Result<Option<ReorgEvent>, ReorgMonitorError> {
        let new_block_height = new_block.header.number;
        
        // Find the common ancestor
        let (common_ancestor_height, common_ancestor_hash) = 
            self.find_common_ancestor_with_block(&new_block)?;
        
        // Collect old chain blocks (from common ancestor to our previous tip)
        let old_chain = self.cache.get_range(
            common_ancestor_height + 1,
            latest_cached_height,
        ).into_iter()
            .map(|(_, _, block)| block)
            .collect::<Vec<_>>();
        
        // For new chain, we only have the new block for now
        // In a real implementation, we might need to fetch intermediate blocks
        let new_chain = vec![new_block.clone()];
        
        let fork_depth = latest_cached_height - common_ancestor_height;
        
        // Calculate metadata
        let transactions_affected = old_chain.iter()
            .map(|b| b.transactions.len())
            .sum::<usize>() + new_chain.iter()
            .map(|b| b.transactions.len())
            .sum::<usize>();
        
        let detection_latency = start_time.elapsed();
        
        let event = ReorgEvent {
            old_chain,
            new_chain,
            common_ancestor: common_ancestor_hash,
            common_ancestor_height,
            fork_depth,
            detected_at: Instant::now(),
            detected_at_block: new_block_height,
            detected_by_provider: provider_index,
            metadata: ReorgMetadata {
                total_difficulty_delta: None, // Would need to track difficulty
                transactions_affected,
                detection_latency,
                consensus_detection: false,
                custom: Default::default(),
            },
        };
        
        // Update cache with new block
        self.cache.insert(new_block_height, new_block.hash(), new_block)?;
        
        Ok(Some(event))
    }
    
    /// Find common ancestor between cached blocks and new block
    fn find_common_ancestor_with_block(
        &self,
        new_block: &Block,
    ) -> Result<(u64, B256), ReorgMonitorError> {
        // First check if the new block's parent is in cache
        if let Some((height, hash, _)) = self.cache.find_common_ancestor(new_block) {
            return Ok((height, hash));
        }
        
        // If not found, we need to walk back further
        // This is a simplified version - in production you'd fetch historical blocks
        Err(ReorgMonitorError::ValidationError(
            "Cannot find common ancestor in cache".to_string()
        ))
    }
}
```

### src/monitor.rs
```rust
use crate::{
    BlockCache, ControlMessage, MonitorStatus, ProviderStrategy, ReorgDetector,
    ReorgEvent, ReorgMonitorConfig, ReorgMonitorError, ReorgMonitorHandle, Result,
};
use alloy_network::Network;
use alloy_provider::Provider;
use alloy_rpc_types::Block;
use async_channel::{bounded, Receiver, Sender};
use futures::{stream::BoxStream, StreamExt};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::RwLock;
use tracing::{debug, error, info, warn};

/// Main reorg monitor implementation
pub struct ReorgMonitor<N: Network> {
    /// Configuration
    config: Arc<RwLock<ReorgMonitorConfig>>,
    
    /// Providers for different endpoints
    providers: Vec<Box<dyn Provider<N>>>,
    
    /// Block cache shared across detector
    cache: Arc<BlockCache>,
    
    /// Reorg detector
    detector: Arc<ReorgDetector>,
    
    /// Event sender
    event_tx: Sender<ReorgEvent>,
    
    /// Control receiver
    control_rx: Receiver<ControlMessage>,
    
    /// Monitor statistics
    stats: Arc<RwLock<MonitorStats>>,
    
    /// Start time
    start_time: Instant,
}

#[derive(Default)]
struct MonitorStats {
    blocks_processed: u64,
    reorgs_detected: usize,
    provider_errors: Vec<usize>,
}

impl<N: Network> ReorgMonitor<N> {
    /// Create a new monitor (internal use)
    pub(crate) async fn new(
        providers: Vec<Box<dyn Provider<N>>>,
        config: ReorgMonitorConfig,
        event_tx: Sender<ReorgEvent>,
        control_rx: Receiver<ControlMessage>,
    ) -> Result<Self> {
        if providers.is_empty() {
            return Err(ReorgMonitorError::NoProviders);
        }
        
        let cache = Arc::new(BlockCache::new(
            config.lookback_depth,
            config.max_cache_memory_mb,
        ));
        
        let detector = Arc::new(ReorgDetector::new(
            cache.clone(),
            config.lookback_depth,
        ));
        
        let stats = Arc::new(RwLock::new(MonitorStats {
            provider_errors: vec![0; providers.len()],
            ..Default::default()
        }));
        
        Ok(Self {
            config: Arc::new(RwLock::new(config)),
            providers,
            cache,
            detector,
            event_tx,
            control_rx,
            stats,
            start_time: Instant::now(),
        })
    }
    
    /// Start monitoring (spawns background task)
    pub async fn start(self) -> Result<()> {
        info!("Starting reorg monitor with {} providers", self.providers.len());
        
        // Create block streams from providers
        let streams = self.create_block_streams().await?;
        
        // Spawn the main monitoring task
        tokio::spawn(async move {
            if let Err(e) = self.run_monitor(streams).await {
                error!("Monitor error: {}", e);
            }
        });
        
        Ok(())
    }
    
    /// Create block streams from all providers
    async fn create_block_streams(&self) -> Result<Vec<BoxStream<'static, Block>>> {
        let config = self.config.read().await;
        let mut streams = Vec::new();
        
        for (idx, provider) in self.providers.iter().enumerate() {
            match self.create_provider_stream(provider, idx, &config).await {
                Ok(stream) => streams.push(stream),
                Err(e) => {
                    warn!("Failed to create stream for provider {}: {}", idx, e);
                    if streams.is_empty() && idx == self.providers.len() - 1 {
                        return Err(ReorgMonitorError::AllProvidersFailed);
                    }
                }
            }
        }
        
        if streams.is_empty() {
            return Err(ReorgMonitorError::AllProvidersFailed);
        }
        
        Ok(streams)
    }
    
    /// Create a block stream for a single provider
    async fn create_provider_stream(
        &self,
        provider: &Box<dyn Provider<N>>,
        provider_index: usize,
        config: &ReorgMonitorConfig,
    ) -> Result<BoxStream<'static, Block>> {
        // Try to subscribe to newHeads if available
        #[cfg(feature = "pubsub")]
        {
            if let Ok(stream) = provider.subscribe_blocks().await {
                info!("Provider {} using WebSocket subscription", provider_index);
                return Ok(Box::pin(stream.map(move |block| {
                    block.map(|b| Block::from(b))
                }).filter_map(|res| async move {
                    match res {
                        Ok(block) => Some(block),
                        Err(e) => {
                            warn!("Block subscription error: {}", e);
                            None
                        }
                    }
                })));
            }
        }
        
        // Fallback to polling
        info!("Provider {} using polling (interval: {:?})", provider_index, config.poll_interval);
        let poll_interval = config.poll_interval;
        let provider = provider.clone();
        
        let stream = async_stream::stream! {
            let mut last_block_number = None;
            let mut interval = tokio::time::interval(poll_interval);
            
            loop {
                interval.tick().await;
                
                match provider.get_block_number().await {
                    Ok(block_number) => {
                        if last_block_number != Some(block_number) {
                            last_block_number = Some(block_number);
                            
                            match provider.get_block_by_number(block_number, false).await {
                                Ok(Some(block)) => yield block,
                                Ok(None) => warn!("Block {} not found", block_number),
                                Err(e) => warn!("Failed to fetch block {}: {}", block_number, e),
                            }
                        }
                    }
                    Err(e) => warn!("Failed to get block number: {}", e),
                }
            }
        };
        
        Ok(Box::pin(stream))
    }
    
    /// Main monitoring loop
    async fn run_monitor(
        self,
        mut streams: Vec<BoxStream<'static, Block>>,
    ) -> Result<()> {
        use futures::select;
        
        info!("Monitor started with {} active streams", streams.len());
        
        // Create a merged stream with provider identification
        let mut indexed_streams: Vec<_> = streams
            .into_iter()
            .enumerate()
            .map(|(idx, stream)| stream.map(move |block| (idx, block)))
            .collect();
        
        loop {
            select! {
                // Handle control messages
                control = self.control_rx.recv() => {
                    match control {
                        Ok(ControlMessage::Shutdown) => {
                            info!("Shutdown requested");
                            break;
                        }
                        Ok(ControlMessage::UpdateConfig(new_config)) => {
                            *self.config.write().await = new_config;
                            info!("Configuration updated");
                        }
                        Ok(ControlMessage::ForceCheck) => {
                            debug!("Force check requested");
                            // In production, implement forced reorg check
                        }
                        Ok(ControlMessage::GetStatus(tx)) => {
                            let status = self.get_status().await;
                            let _ = tx.send(status);
                        }
                        Err(_) => {
                            warn!("Control channel closed");
                            break;
                        }
                    }
                }
                
                // Handle blocks from providers
                block = select_all_streams(&mut indexed_streams) => {
                    if let Some((provider_idx, block)) = block {
                        self.handle_new_block(provider_idx, block).await;
                    }
                }
            }
        }
        
        info!("Monitor stopped");
        Ok(())
    }
    
    /// Handle a new block from a provider
    async fn handle_new_block(&self, provider_index: usize, block: Block) {
        debug!(
            "New block from provider {}: {} ({})",
            provider_index,
            block.header.number,
            block.hash()
        );
        
        // Update stats
        {
            let mut stats = self.stats.write().await;
            stats.blocks_processed += 1;
        }
        
        // Process block through detector
        match self.detector.process_new_block(block, provider_index) {
            Ok(Some(event)) => {
                info!(
                    "Reorg detected! Depth: {}, Common ancestor: {:?}",
                    event.fork_depth,
                    event.common_ancestor
                );
                
                // Update stats
                {
                    let mut stats = self.stats.write().await;
                    stats.reorgs_detected += 1;
                }
                
                // Send event
                if let Err(e) = self.event_tx.send(event).await {
                    error!("Failed to send reorg event: {}", e);
                }
            }
            Ok(None) => {
                // No reorg, normal block
            }
            Err(e) => {
                warn!("Error processing block: {}", e);
                
                // Update error stats
                let mut stats = self.stats.write().await;
                if provider_index < stats.provider_errors.len() {
                    stats.provider_errors[provider_index] += 1;
                }
            }
        }
    }
    
    /// Get current monitor status
    async fn get_status(&self) -> MonitorStatus {
        let stats = self.stats.read().await;
        let cache_size = self.cache.len();
        let current_height = self.cache.get_latest()
            .map(|(height, _, _)| height);
        
        MonitorStatus {
            is_running: true,
            providers_connected: self.providers.len() - 
                stats.provider_errors.iter().filter(|&&e| e > 10).count(),
            current_block_height: current_height,
            blocks_in_cache: cache_size,
            reorgs_detected: stats.reorgs_detected,
            uptime: self.start_time.elapsed(),
        }
    }
}

/// Helper function to select from multiple streams
async fn select_all_streams<T>(
    streams: &mut [impl futures::Stream<Item = T> + Unpin],
) -> Option<T> {
    use futures::stream::SelectAll;
    
    if streams.is_empty() {
        return None;
    }
    
    // This is a simplified version - in production use SelectAll
    for stream in streams.iter_mut() {
        if let Some(item) = stream.next().await {
            return Some(item);
        }
    }
    
    None
}
```

### src/builder.rs
```rust
use crate::{
    ReorgMonitor, ReorgMonitorConfig, ReorgMonitorError, ReorgMonitorHandle,
    Result, ProviderStrategy,
};
use alloy_network::Network;
use alloy_provider::{Provider, ProviderBuilder as AlloyProviderBuilder};
use async_channel::bounded;
use std::time::Duration;

/// Builder for constructing a ReorgMonitor
pub struct ReorgMonitorBuilder<N: Network = alloy_network::Ethereum> {
    providers: Vec<Box<dyn Provider<N>>>,
    config: ReorgMonitorConfig,
}

impl<N: Network> Default for ReorgMonitorBuilder<N> {
    fn default() -> Self {
        Self::new()
    }
}

impl<N: Network> ReorgMonitorBuilder<N> {
    /// Create a new builder with default configuration
    pub fn new() -> Self {
        Self {
            providers: Vec::new(),
            config: ReorgMonitorConfig::default(),
        }
    }
    
    /// Add a provider to monitor
    pub fn add_provider<P: Provider<N> + 'static>(mut self, provider: P) -> Self {
        self.providers.push(Box::new(provider));
        self
    }
    
    /// Add a provider from an endpoint URL
    pub async fn add_endpoint(mut self, url: &str) -> Result<Self> {
        let provider = AlloyProviderBuilder::new()
            .connect(url)
            .await
            .map_err(|e| ReorgMonitorError::Transport(e))?;
        
        Ok(self.add_provider(provider))
    }
    
    /// Add multiple endpoints
    pub async fn add_endpoints<I, S>(mut self, urls: I) -> Result<Self>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        for url in urls {
            self = self.add_endpoint(url.as_ref()).await?;
        }
        Ok(self)
    }
    
    /// Set the lookback depth (number of blocks to keep in cache)
    pub fn lookback_depth(mut self, depth: u64) -> Self {
        self.config.lookback_depth = depth;
        self
    }
    
    /// Set the confirmation delay (blocks to wait before considering final)
    pub fn confirmation_delay(mut self, delay: u64) -> Self {
        self.config.confirmation_delay = delay;
        self
    }
    
    /// Set the event channel size
    pub fn channel_size(mut self, size: usize) -> Self {
        self.config.channel_size = size;
        self
    }
    
    /// Set the polling interval for HTTP providers
    pub fn poll_interval(mut self, interval: Duration) -> Self {
        self.config.poll_interval = interval;
        self
    }
    
    /// Set the RPC request timeout
    pub fn request_timeout(mut self, timeout: Duration) -> Self {
        self.config.request_timeout = timeout;
        self
    }
    
    /// Set the provider strategy
    pub fn provider_strategy(mut self, strategy: ProviderStrategy) -> Self {
        self.config.provider_strategy = strategy;
        self
    }
    
    /// Enable or disable consensus validation
    pub fn validate_consensus(mut self, validate: bool) -> Self {
        self.config.validate_consensus = validate;
        self
    }
    
    /// Set maximum cache memory in MB
    pub fn max_cache_memory_mb(mut self, mb: usize) -> Self {
        self.config.max_cache_memory_mb = mb;
        self
    }
    
    /// Enable or disable single block reorg events
    pub fn emit_single_block_reorgs(mut self, emit: bool) -> Self {
        self.config.emit_single_block_reorgs = emit;
        self
    }
    
    /// Set custom configuration
    pub fn with_config(mut self, config: ReorgMonitorConfig) -> Self {
        self.config = config;
        self
    }
    
    /// Build and start the monitor
    pub async fn build(self) -> Result<ReorgMonitorHandle> {
        if self.providers.is_empty() {
            return Err(ReorgMonitorError::NoProviders);
        }
        
        // Validate configuration
        if self.config.lookback_depth == 0 {
            return Err(ReorgMonitorError::InvalidConfig(
                "lookback_depth must be greater than 0".to_string()
            ));
        }
        
        if self.config.channel_size == 0 {
            return Err(ReorgMonitorError::InvalidConfig(
                "channel_size must be greater than 0".to_string()
            ));
        }
        
        // Create channels
        let (event_tx, event_rx) = bounded(self.config.channel_size);
        let (control_tx, control_rx) = bounded(8);
        
        // Create monitor
        let monitor = ReorgMonitor::new(
            self.providers,
            self.config,
            event_tx,
            control_rx,
        ).await?;
        
        // Start monitoring
        monitor.start().await?;
        
        Ok(ReorgMonitorHandle {
            event_rx,
            control_tx,
        })
    }
}
```

### src/lib.rs
```rust
//! # Alloy Reorg Monitor
//! 
//! Real-time blockchain reorganization detection for Ethereum and EVM-compatible chains.
//! 
//! ## Features
//! 
//! - Multi-provider support for redundancy
//! - Configurable reorg detection depth  
//! - Event-driven architecture with async/await
//! - Support for HTTP, WebSocket, and IPC connections
//! - Minimal memory footprint with efficient caching
//! 
//! ## Quick Start
//! 
//! ```no_run
//! use alloy_reorg_monitor::{ReorgMonitorBuilder, ReorgMonitorExt};
//! use alloy_provider::ProviderBuilder;
//! 
//! #[tokio::main]
//! async fn main() -> Result<(), Box<dyn std::error::Error>> {
//!     // Using the extension trait
//!     let provider = ProviderBuilder::new()
//!         .connect("https://eth.llamarpc.com")
//!         .await?;
//!     
//!     let mut handle = provider
//!         .reorg_monitor()
//!         .lookback_depth(128)
//!         .build()
//!         .await?;
//!     
//!     // Listen for reorg events
//!     while let Ok(event) = handle.recv().await {
//!         println!("Reorg detected! Depth: {}", event.fork_depth);
//!     }
//!     
//!     Ok(())
//! }
//! ```

#![warn(missing_docs, unreachable_pub, unused_crate_dependencies)]
#![deny(unused_must_use, rust_2018_idioms)]
#![doc(test(
    no_crate_inject,
    attr(deny(warnings, rust_2018_idioms), allow(dead_code, unused_variables))
))]

mod builder;
mod cache;
mod detector;
mod error;
mod monitor;
mod provider_pool;
mod types;

pub use builder::ReorgMonitorBuilder;
pub use error::{ReorgMonitorError, Result};
pub use monitor::ReorgMonitor;
pub use types::{
    ControlMessage, MonitorStatus, ProviderStrategy, ReorgEvent, 
    ReorgMetadata, ReorgMonitorConfig, ReorgMonitorHandle,
};

use alloy_network::Network;
use alloy_provider::Provider;

/// Extension trait for convenient reorg monitor creation
pub trait ReorgMonitorExt<N: Network>: Provider<N> + Sized + 'static {
    /// Create a reorg monitor builder with this provider
    fn reorg_monitor(self) -> ReorgMonitorBuilder<N> {
        ReorgMonitorBuilder::new().add_provider(self)
    }
}

impl<P, N> ReorgMonitorExt<N> for P 
where
    P: Provider<N> + 'static,
    N: Network,
{}

// Re-export commonly used types
pub mod prelude {
    pub use crate::{
        ReorgMonitorBuilder, ReorgMonitorExt, ReorgEvent,
        ReorgMonitorConfig, ReorgMonitorHandle, Result,
    };
}
```

## API Design

### Public Methods

```rust
impl ReorgMonitorHandle {
    /// Receive the next reorg event
    pub async fn recv(&mut self) -> Result<ReorgEvent> {
        self.event_rx.recv().await
            .map_err(|_| ReorgMonitorError::ChannelClosed)
    }
    
    /// Try to receive a reorg event without blocking
    pub fn try_recv(&mut self) -> Result<Option<ReorgEvent>> {
        match self.event_rx.try_recv() {
            Ok(event) => Ok(Some(event)),
            Err(async_channel::TryRecvError::Empty) => Ok(None),
            Err(async_channel::TryRecvError::Closed) => {
                Err(ReorgMonitorError::ChannelClosed)
            }
        }
    }
    
    /// Shutdown the monitor
    pub async fn shutdown(self) -> Result<()> {
        self.control_tx.send(ControlMessage::Shutdown).await
            .map_err(|_| ReorgMonitorError::ChannelClosed)
    }
    
    /// Update the monitor configuration
    pub async fn update_config(&self, config: ReorgMonitorConfig) -> Result<()> {
        self.control_tx.send(ControlMessage::UpdateConfig(config)).await
            .map_err(|_| ReorgMonitorError::ChannelClosed)
    }
    
    /// Get the current status
    pub async fn status(&self) -> Result<MonitorStatus> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        self.control_tx.send(ControlMessage::GetStatus(tx)).await
            .map_err(|_| ReorgMonitorError::ChannelClosed)?;
        rx.await.map_err(|_| ReorgMonitorError::ChannelClosed)
    }
    
    /// Convert to a stream of reorg events
    pub fn into_stream(self) -> impl futures::Stream<Item = ReorgEvent> {
        async_stream::stream! {
            let mut handle = self;
            while let Ok(event) = handle.recv().await {
                yield event;
            }
        }
    }
}
```

## Algorithms

### Reorg Detection Algorithm

```
1. For each new block B:
   a. Check if B.parent_hash exists in cache
   b. If yes:
      - This extends the chain normally
      - Add B to cache
      - Continue
   c. If no:
      - Potential reorg detected
      - Continue to step 2

2. Reorg Detection:
   a. Get latest cached block L
   b. If B.number <= L.number:
      - Definite reorg
      - Continue to step 3
   c. If B.number == L.number + 1 AND B.parent_hash != L.hash:
      - Single block reorg
      - Continue to step 3
   d. Otherwise:
      - Gap in knowledge, not a reorg
      - Add B to cache and continue

3. Find Common Ancestor:
   a. Walk back through cache from L
   b. For each cached block C:
      - If C.hash == B.parent_hash: found ancestor
      - If C.number < B.number - lookback_depth: give up
   c. If no ancestor found, error

4. Construct Reorg Event:
   a. old_chain = blocks from ancestor to L
   b. new_chain = [B] (extend if needed)
   c. Calculate metadata
   d. Emit event
```

### Multi-Provider Consensus Algorithm

```
1. Maintain separate block streams for each provider
2. For each block from provider P:
   a. If strategy == FirstAvailable:
      - Process immediately
   b. If strategy == Consensus:
      - Store block in pending map
      - Check if majority providers agree
      - Process if consensus reached
   c. If strategy == All:
      - Process all blocks independently
```

## Error Handling

### Provider Failure Handling

```rust
// Automatic retry with exponential backoff
async fn handle_provider_error(
    provider_index: usize,
    error: TransportError,
    retry_count: &mut u32,
) -> bool {
    if error.is_retry_able() && *retry_count < MAX_RETRIES {
        let delay = Duration::from_millis(100 * 2u64.pow(*retry_count));
        tokio::time::sleep(delay).await;
        *retry_count += 1;
        true // retry
    } else {
        false // give up
    }
}
```

### Recovery Strategies

1. **Provider Failover**: Automatically switch to backup providers
2. **Gap Filling**: Fetch missing blocks when detected
3. **Cache Reconstruction**: Rebuild cache from providers after errors
4. **Graceful Degradation**: Continue with reduced functionality

## Testing Strategy

### Unit Tests

```rust
// tests/unit/detector_test.rs
#[cfg(test)]
mod tests {
    use super::*;
    
    #[test]
    fn test_simple_reorg_detection() {
        // Create mock blocks
        let block_a = create_mock_block() // TODO: complete implementation
    }
    
    #[test] 
    fn test_deep_reorg_detection() {
        // Test reorg deeper than single block
    }
    
    #[test]
    fn test_no_reorg_normal_extension() {
        // Test normal chain extension
    }
}
```

### Integration Tests

```rust
// tests/integration/reorg_scenarios_test.rs
#[tokio::test]
async fn test_anvil_reorg_detection() {
    use alloy_node_bindings::Anvil;
    
    // Start Anvil instance
    let anvil = Anvil::new().spawn();
    
    // Create monitor
    let handle = ReorgMonitorBuilder::new()
        .add_endpoint(&anvil.endpoint())
        .await
        .unwrap()
        .build()
        .await
        .unwrap();
    
    // Mine blocks
    // Trigger reorg
    // Assert event received
}
```

## Performance Considerations

### Memory Management

1. **Block Cache Size**: Limited by count and memory usage
2. **Transaction Pruning**: Store only necessary transaction data
3. **LRU Eviction**: Remove least recently used blocks
4. **Memory Monitoring**: Track and limit total memory usage

### CPU Optimization

1. **Parallel Processing**: Process multiple providers concurrently
2. **Batch Operations**: Group RPC calls where possible
3. **Lazy Evaluation**: Compute metadata only when needed
4. **Efficient Data Structures**: Use appropriate collections

### Network Optimization

1. **Connection Pooling**: Reuse HTTP connections
2. **Request Batching**: Combine multiple requests
3. **Compression**: Enable gzip for HTTP transport
4. **Rate Limiting**: Respect provider limits

## Examples

### Basic Example

```rust
// examples/basic.rs
use alloy_provider::ProviderBuilder;
use alloy_reorg_monitor::ReorgMonitorExt;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Initialize logging
    tracing_subscriber::fmt::init();
    
    // Create provider and monitor
    let provider = ProviderBuilder::new()
        .connect("https://eth.llamarpc.com")
        .await?;
    
    let mut handle = provider
        .reorg_monitor()
        .lookback_depth(128)
        .build()
        .await?;
    
    println!("Monitoring for reorgs...");
    
    // Process events
    while let Ok(event) = handle.recv().await {
        println!("🚨 Reorg detected!");
        println!("  Depth: {} blocks", event.fork_depth);
        println!("  Common ancestor: {:?}", event.common_ancestor);
        println!("  Transactions affected: {}", event.metadata.transactions_affected);
        
        // Handle the reorg
        handle_reorg(event).await?;
    }
    
    Ok(())
}

async fn handle_reorg(event: ReorgEvent) -> Result<(), Box<dyn std::error::Error>> {
    // Application-specific reorg handling
    println!("Handling reorg...");
    
    // Reprocess transactions from old chain
    for block in &event.old_chain {
        println!("  Reverting block {}", block.header.number);
    }
    
    // Process new chain blocks
    for block in &event.new_chain {
        println!("  Processing new block {}", block.header.number);
    }
    
    Ok(())
}
```

### Multi-Endpoint Example

```rust
// examples/multi_endpoint.rs
use alloy_reorg_monitor::{ReorgMonitorBuilder, ProviderStrategy};
use std::time::Duration;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt::init();
    
    // Create monitor with multiple endpoints
    let handle = ReorgMonitorBuilder::new()
        .add_endpoint("https://eth.llamarpc.com").await?
        .add_endpoint("https://rpc.ankr.com/eth").await?
        .add_endpoint("wss://mainnet.infura.io/ws/v3/YOUR_PROJECT_ID").await?
        .lookback_depth(256)
        .confirmation_delay(2)
        .provider_strategy(ProviderStrategy::Consensus { min_agreement: 2 })
        .poll_interval(Duration::from_millis(500))
        .validate_consensus(true)
        .build()
        .await?;
    
    // Convert to stream for easier processing
    let mut stream = handle.into_stream();
    
    while let Some(event) = stream.next().await {
        if event.metadata.consensus_detection {
            println!("✅ Reorg confirmed by consensus!");
        } else {
            println!("⚠️  Reorg detected by single provider");
        }
        
        // Log details
        tracing::info!(
            fork_depth = event.fork_depth,
            provider = event.detected_by_provider,
            "Reorg event"
        );
    }
    
    Ok(())
}
```

### Advanced Configuration Example

```rust
// examples/advanced.rs
use alloy_reorg_monitor::{ReorgMonitorBuilder, ReorgMonitorConfig, ProviderStrategy};
use alloy_provider::ProviderBuilder;
use std::time::Duration;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Custom configuration
    let config = ReorgMonitorConfig {
        lookback_depth: 1000,
        confirmation_delay: 6,
        channel_size: 256,
        poll_interval: Duration::from_millis(250),
        request_timeout: Duration::from_secs(60),
        provider_strategy: ProviderStrategy::Consensus { min_agreement: 3 },
        validate_consensus: true,
        max_cache_memory_mb: 500,
        emit_single_block_reorgs: false,
    };
    
    // Create providers with custom settings
    let provider1 = ProviderBuilder::new()
        .with_recommended_fillers()
        .connect("https://eth.llamarpc.com")
        .await?;
    
    let provider2 = ProviderBuilder::new()
        .with_recommended_fillers()
        .connect("https://rpc.ankr.com/eth")
        .await?;
    
    // Build monitor
    let mut handle = ReorgMonitorBuilder::new()
        .add_provider(provider1)
        .add_provider(provider2)
        .with_config(config)
        .build()
        .await?;
    
    // Monitor with status checking
    let status_handle = handle.clone();
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_secs(60)).await;
            if let Ok(status) = status_handle.status().await {
                println!("Monitor Status: {:?}", status);
            }
        }
    });
    
    // Process events with filtering
    while let Ok(event) = handle.recv().await {
        // Only process significant reorgs
        if event.fork_depth >= 2 {
            println!("Significant reorg: {} blocks deep", event.fork_depth);
            
            // Application-specific handling
            if event.fork_depth > 10 {
                // Emergency handling for deep reorgs
                emergency_reorg_handler(event).await?;
            } else {
                // Normal reorg handling
                normal_reorg_handler(event).await?;
            }
        }
    }
    
    Ok(())
}

async fn emergency_reorg_handler(event: ReorgEvent) -> Result<(), Box<dyn std::error::Error>> {
    // Pause operations, alert team, etc.
    println!("🚨 EMERGENCY: Deep reorg detected!");
    Ok(())
}

async fn normal_reorg_handler(event: ReorgEvent) -> Result<(), Box<dyn std::error::Error>> {
    // Standard reorg handling
    println!("Handling normal reorg");
    Ok(())
}
```

## Edge Cases and Considerations

### 1. Network Partitions
- Providers may see different chains during network splits
- Solution: Consensus mechanism with majority agreement

### 2. Provider Discrepancies
- Different providers may have different sync states
- Solution: Confirmation delays and consensus validation

### 3. Memory Pressure
- Large reorgs could exceed memory limits
- Solution: Streaming processing and memory limits

### 4. High Frequency Reorgs
- Rapid reorgs could overflow event channel
- Solution: Backpressure and channel size limits

### 5. Provider Rate Limits
- Too many requests could hit rate limits
- Solution: Adaptive polling intervals

### 6. WebSocket Disconnections
- Long-lived connections may drop
- Solution: Automatic reconnection with exponential backoff

### 7. Block Uncle/Ommer Handling
- Uncles are not reorgs but may confuse detection
- Solution: Proper parent hash validation

### 8. Genesis Block Edge Case
- No parent for genesis block
- Solution: Special handling for block 0

### 9. Fast Sync Gaps
- Providers may have gaps during fast sync
- Solution: Gap detection and handling

### 10. Shutdown and Cleanup
- Graceful shutdown of all tasks
- Solution: Proper task cancellation and resource cleanup

## Implementation Checklist

- [ ] Project setup and dependencies
- [ ] Core types and error definitions
- [ ] Block cache implementation
- [ ] Reorg detection algorithm
- [ ] Multi-provider support
- [ ] Builder pattern API
- [ ] Event streaming
- [ ] Provider failure handling
- [ ] Consensus validation
- [ ] Memory management
- [ ] Unit tests
- [ ] Integration tests
- [ ] Documentation
- [ ] Examples
- [ ] Benchmarks
- [ ] CI/CD setup

## Additional Notes

1. **Versioning**: Follow semantic versioning
2. **MSRV**: Minimum supported Rust version should match Alloy's
3. **Feature Flags**: Consider optional features for advanced functionality
4. **Metrics**: Consider adding prometheus metrics support
5. **Tracing**: Use tracing crate for structured logging
6. **Security**: No signing keys or sensitive data in monitor
7. **Licensing**: Dual MIT/Apache-2.0 to match Alloy