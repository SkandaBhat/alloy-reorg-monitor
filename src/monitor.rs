use crate::{ChainEvent, Config, ControlMsg, Detector, ReorgError, Result};
use alloy_network::Ethereum;
use alloy_primitives::B256;
use alloy_provider::Provider;
use async_channel::{Receiver, Sender};
use futures::StreamExt;
use std::time::Duration;
use tokio::time::interval;

/// Main monitor runtime
pub struct ReorgMonitor {
    provider: Box<dyn Provider<Ethereum>>,
    detector: Detector,
    cfg: Config,
    event_tx: Sender<ChainEvent>,
    control_rx: Receiver<ControlMsg>,
}

impl ReorgMonitor {
    /// Create a new monitor (internal - use builder)
    pub(crate) async fn new(
        provider: Box<dyn Provider<Ethereum>>,
        cfg: Config,
        event_tx: Sender<ChainEvent>,
        control_rx: Receiver<ControlMsg>,
    ) -> Result<Self> {
        // Fetch genesis block
        let genesis = provider
            .get_block_by_number(0.into())
            .await
            .map_err(|e| ReorgError::Provider(e.to_string()))?
            .ok_or_else(|| ReorgError::Provider("Genesis block not found".to_string()))?;

        let detector = Detector::new(genesis, cfg.lookback);

        Ok(Self {
            provider,
            detector,
            cfg,
            event_tx,
            control_rx,
        })
    }

    /// Run the monitor - infinite future that processes blocks
    pub async fn run(mut self) -> Result<()> {
        tracing::info!("Starting reorg monitor");

        // Try to subscribe to new blocks
        match self.subscribe_blocks().await {
            Ok(()) => {}
            Err(e) => {
                tracing::warn!(
                    "Failed to subscribe to blocks: {}, falling back to polling",
                    e
                );
                self.poll_blocks().await?;
            }
        }

        Ok(())
    }

    /// Subscribe to new blocks via WebSocket or watch blocks via polling
    async fn subscribe_blocks(&mut self) -> Result<()> {
        // Note: Since we're using a boxed provider trait object, we can't directly
        // check for pubsub support or use subscribe_blocks(). The subscribe_blocks()
        // method would need to be added to the Provider trait itself.
        // 
        // For optimal performance with WebSocket/IPC connections, users should
        // ensure their transport is configured correctly. watch_blocks() will
        // automatically use the most efficient method available.
        
        tracing::info!("Starting block monitoring with watch_blocks");
        
        let poller = self.provider.watch_blocks().await
            .map_err(|e| ReorgError::Provider(format!("Failed to watch blocks: {}", e)))?;
        
        // watch_blocks returns Vec<B256>, so we need to flatten the stream
        let stream = poller.into_stream().flat_map(|hashes| {
            futures::stream::iter(hashes)
        });
        
        self.process_block_stream(stream).await
    }

    /// Poll for new blocks via HTTP
    async fn poll_blocks(&mut self) -> Result<()> {
        let mut ticker = interval(Duration::from_millis(self.cfg.poll_interval_ms));
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

        // Don't wait for the first tick
        ticker.reset();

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
        let block_number = self
            .provider
            .get_block_number()
            .await
            .map_err(|e| ReorgError::Provider(e.to_string()))?;

        tracing::debug!("Latest block number: {}", block_number);

        // Always try to process the latest block first
        let latest_block = self
            .provider
            .get_block_by_number(block_number.into())
            .await
            .map_err(|e| ReorgError::Provider(e.to_string()))?
            .ok_or_else(|| ReorgError::Provider(format!("Block {} not found", block_number)))?;

        tracing::debug!(
            "Latest block {} (hash: {}, parent: {})",
            block_number,
            latest_block.header.hash,
            latest_block.header.parent_hash
        );

        // Check if we need to catch up on missed blocks or fetch reorganized chain
        let current_tip = self.detector.tip_height();

        // If the latest block's parent is not in our tree, we need to fetch the chain
        if !self.detector.has_block(&latest_block.header.parent_hash) && block_number > 0 {
            tracing::warn!(
                "Parent {} of block {} not in tree. Fetching missing chain...",
                latest_block.header.parent_hash,
                block_number
            );

            // Walk back and collect blocks until we find one we know
            let mut blocks_to_process = vec![latest_block];
            let mut current_num = block_number;

            let fetch_start = std::time::Instant::now();
            
            // Limit how far back we fetch based on lookback depth
            let min_block = block_number.saturating_sub(self.cfg.lookback);

            while current_num > 0 && current_num > min_block {
                tracing::info!("Fetching block {}", current_num);
                current_num -= 1;
                let block = self
                    .provider
                    .get_block_by_number(current_num.into())
                    .await
                    .map_err(|e| ReorgError::Provider(e.to_string()))?
                    .ok_or_else(|| {
                        ReorgError::Provider(format!("Block {} not found", current_num))
                    })?;

                let block_hash = block.header.hash;
                let parent_hash = block.header.parent_hash;

                tracing::debug!(
                    "Fetched block {} (hash: {}, parent: {})",
                    current_num,
                    block_hash,
                    parent_hash
                );

                blocks_to_process.push(block);

                // Stop if we found a block we already have
                if self.detector.has_block(&block_hash) {
                    tracing::info!("Found known block {} at height {}", block_hash, current_num);
                    break;
                }

                // Stop if we reached a block whose parent we have
                if self.detector.has_block(&parent_hash) {
                    tracing::info!(
                        "Found known parent {} at height {}",
                        parent_hash,
                        current_num - 1
                    );
                    break;
                }
            }
            
            // If we hit the lookback limit, log a warning
            if current_num <= min_block && current_num > 0 {
                tracing::warn!(
                    "Reached lookback limit of {} blocks. Cannot fetch block {} or earlier",
                    self.cfg.lookback,
                    current_num
                );
            }

            tracing::info!(
                "Fetched {} blocks in {:?}",
                blocks_to_process.len(),
                fetch_start.elapsed()
            );

            // If we couldn't connect to any known block and we're starting from genesis,
            // we need to handle this edge case by starting fresh from the oldest fetched block
            let start_fresh = !blocks_to_process.is_empty() && 
                             self.detector.tip_height() == 0 && 
                             blocks_to_process.iter().all(|b| {
                                 !self.detector.has_block(&b.header.hash) && 
                                 !self.detector.has_block(&b.header.parent_hash)
                             });
            
            if start_fresh {
                tracing::warn!(
                    "Starting fresh from block {} due to large gap from genesis",
                    blocks_to_process.last().map(|b| b.header.number).unwrap_or(0)
                );
                
                // Find the oldest block we fetched and use it as our new starting point
                if let Some(oldest_block) = blocks_to_process.last() {
                    // Re-initialize the detector with this block as the new "genesis"
                    self.detector = Detector::new(oldest_block.clone(), self.cfg.lookback);
                    
                    // Remove the oldest block since it's now our genesis
                    blocks_to_process.pop();
                }
            }

            // Process blocks in forward order (oldest to newest)
            blocks_to_process.reverse();

            let process_start = std::time::Instant::now();
            tracing::debug!("Processing {} fetched blocks...", blocks_to_process.len());

            for block in blocks_to_process {
                let block_num = block.header.number;
                tracing::debug!(
                    "Processing fetched block {} (hash: {}, parent: {})",
                    block_num,
                    block.header.hash,
                    block.header.parent_hash
                );

                // Process through detector immediately
                if let Some(event) = self.detector.observe(block)? {
                    match &event {
                        ChainEvent::Reorg(reorg) => {
                            tracing::info!(
                                "Reorg detected! Depth: {}, ancestor: {:?} (detection took {:?} from fetch)",
                                reorg.depth,
                                reorg.ancestor,
                                fetch_start.elapsed()
                            );
                        }
                        ChainEvent::Fork(fork) => {
                            tracing::info!(
                                "Fork detected! Competing blocks at height {} (detection took {:?} from fetch)",
                                fork.competing_block.header.number,
                                fetch_start.elapsed()
                            );
                        }
                        ChainEvent::NewBlock(new_block) => {
                            tracing::debug!(
                                "New block {} at height {} (extension: {})",
                                new_block.block.header.hash,
                                new_block.block.header.number,
                                new_block.is_tip_extension
                            );
                        }
                    }

                    // Send event immediately
                    if let Err(_) = self.event_tx.send(event).await {
                        tracing::error!("Failed to send chain event - receiver dropped");
                        return Err(ReorgError::Channel);
                    }
                }
            }

            tracing::debug!(
                "Processed blocks in {:?} (total time from fetch: {:?})",
                process_start.elapsed(),
                fetch_start.elapsed()
            );

            Ok(block_number)
        } else if block_number > current_tip + 1 {
            tracing::info!(
                "Gap detected! Current tip: {}, latest: {}. Catching up...",
                current_tip,
                block_number
            );

            // Process all missed blocks
            for num in (current_tip + 1)..=block_number {
                let block = self
                    .provider
                    .get_block_by_number(num.into())
                    .await
                    .map_err(|e| ReorgError::Provider(e.to_string()))?
                    .ok_or_else(|| ReorgError::Provider(format!("Block {} not found", num)))?;

                tracing::debug!(
                    "Processing block {} (hash: {}, parent: {})",
                    num,
                    block.header.hash,
                    block.header.parent_hash
                );

                // Process through detector
                if let Some(event) = self.detector.observe(block)? {
                    match &event {
                        ChainEvent::Reorg(reorg) => {
                            tracing::info!(
                                "Reorg detected! Depth: {}, ancestor: {:?}",
                                reorg.depth,
                                reorg.ancestor
                            );
                        }
                        ChainEvent::Fork(fork) => {
                            tracing::info!(
                                "Fork detected! Competing blocks at height {}",
                                fork.competing_block.header.number
                            );
                        }
                        ChainEvent::NewBlock(new_block) => {
                            tracing::debug!(
                                "New block {} at height {} (extension: {})",
                                new_block.block.header.hash,
                                new_block.block.header.number,
                                new_block.is_tip_extension
                            );
                        }
                    }

                    // Send event
                    if let Err(_) = self.event_tx.send(event).await {
                        tracing::error!("Failed to send chain event - receiver dropped");
                        return Err(ReorgError::Channel);
                    }
                }
            }

            Ok(block_number)
        } else {
            // Just process the latest block
            let block = self
                .provider
                .get_block_by_number(block_number.into())
                .await
                .map_err(|e| ReorgError::Provider(e.to_string()))?
                .ok_or_else(|| ReorgError::Provider(format!("Block {} not found", block_number)))?;

            tracing::debug!(
                "Processing block {} (hash: {}, parent: {})",
                block_number,
                block.header.hash,
                block.header.parent_hash
            );

            // Process through detector
            if let Some(event) = self.detector.observe(block)? {
                match &event {
                    ChainEvent::Reorg(reorg) => {
                        tracing::info!(
                            "Reorg detected! Depth: {}, ancestor: {:?}",
                            reorg.depth,
                            reorg.ancestor
                        );
                    }
                    ChainEvent::Fork(fork) => {
                        tracing::info!(
                            "Fork detected! Competing blocks at height {}",
                            fork.competing_block.header.number
                        );
                    }
                    ChainEvent::NewBlock(new_block) => {
                        tracing::debug!(
                            "New block {} at height {} (extension: {})",
                            new_block.block.header.hash,
                            new_block.block.header.number,
                            new_block.is_tip_extension
                        );
                    }
                }

                // Send event
                if let Err(_) = self.event_tx.send(event).await {
                    tracing::error!("Failed to send chain event - receiver dropped");
                    return Err(ReorgError::Channel);
                }
            }

            Ok(block_number)
        }
    }
    
    /// Process a stream of block hashes (from subscription or watch)
    async fn process_block_stream<S>(&mut self, mut stream: S) -> Result<()>
    where
        S: StreamExt<Item = B256> + Unpin + Send,
    {
        loop {
            tokio::select! {
                Some(block_hash) = stream.next() => {
                    // Fetch the full block
                    match self.provider.get_block_by_hash(block_hash).await {
                        Ok(Some(block)) => {
                            let block_number = block.header.number;
                            
                            // Check if parent exists in our tree
                            if !self.detector.has_block(&block.header.parent_hash) && block_number > 0 {
                                // We have a gap, need to fetch missing blocks
                                self.handle_missing_parent(block).await?;
                            } else {
                                // Process through detector
                                if let Some(event) = self.detector.observe(block)? {
                                    match &event {
                                        ChainEvent::Reorg(reorg) => {
                                            tracing::info!(
                                                "Reorg detected! Depth: {}, ancestor: {:?}",
                                                reorg.depth,
                                                reorg.ancestor
                                            );
                                        }
                                        ChainEvent::Fork(fork) => {
                                            tracing::info!(
                                                "Fork detected! Competing blocks at height {}",
                                                fork.competing_block.header.number
                                            );
                                        }
                                        ChainEvent::NewBlock(new_block) => {
                                            tracing::debug!(
                                                "New block {} at height {} (extension: {})",
                                                new_block.block.header.hash,
                                                new_block.block.header.number,
                                                new_block.is_tip_extension
                                            );
                                        }
                                    }

                                    // Send event
                                    if let Err(_) = self.event_tx.send(event).await {
                                        tracing::error!("Failed to send chain event - receiver dropped");
                                        return Err(ReorgError::Channel);
                                    }
                                }
                            }
                        }
                        Ok(None) => {
                            tracing::warn!("Block {} not found", block_hash);
                        }
                        Err(e) => {
                            tracing::error!("Error fetching block {}: {}", block_hash, e);
                        }
                    }
                }
                
                msg = self.control_rx.recv() => {
                    match msg {
                        Ok(ControlMsg::Shutdown) => {
                            tracing::info!("Shutdown requested");
                            return Ok(());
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
    
    /// Handle missing parent by fetching the chain
    async fn handle_missing_parent(&mut self, latest_block: alloy_rpc_types::Block) -> Result<()> {
        let block_number = latest_block.header.number;
        
        tracing::warn!(
            "Parent {} of block {} not in tree. Fetching missing chain...",
            latest_block.header.parent_hash,
            block_number
        );

        // Reuse the existing logic from fetch_and_process_latest
        let mut blocks_to_process = vec![latest_block];
        let mut current_num = block_number;
        
        let fetch_start = std::time::Instant::now();
        let min_block = block_number.saturating_sub(self.cfg.lookback);

        while current_num > 0 && current_num > min_block {
            current_num -= 1;
            let block = self
                .provider
                .get_block_by_number(current_num.into())
                .await
                .map_err(|e| ReorgError::Provider(e.to_string()))?
                .ok_or_else(|| {
                    ReorgError::Provider(format!("Block {} not found", current_num))
                })?;

            let block_hash = block.header.hash;
            let parent_hash = block.header.parent_hash;

            blocks_to_process.push(block);

            // Stop if we found a block we already have
            if self.detector.has_block(&block_hash) {
                tracing::info!("Found known block {} at height {}", block_hash, current_num);
                break;
            }

            // Stop if we reached a block whose parent we have
            if self.detector.has_block(&parent_hash) {
                tracing::info!(
                    "Found known parent {} at height {}",
                    parent_hash,
                    current_num - 1
                );
                break;
            }
        }
        
        // Handle fresh start if needed
        let start_fresh = !blocks_to_process.is_empty() && 
                         self.detector.tip_height() == 0 && 
                         blocks_to_process.iter().all(|b| {
                             !self.detector.has_block(&b.header.hash) && 
                             !self.detector.has_block(&b.header.parent_hash)
                         });
        
        if start_fresh {
            tracing::warn!(
                "Starting fresh from block {} due to large gap from genesis",
                blocks_to_process.last().map(|b| b.header.number).unwrap_or(0)
            );
            
            if let Some(oldest_block) = blocks_to_process.last() {
                self.detector = Detector::new(oldest_block.clone(), self.cfg.lookback);
                blocks_to_process.pop();
            }
        }

        // Process blocks in forward order
        blocks_to_process.reverse();
        
        for block in blocks_to_process {
            if let Some(event) = self.detector.observe(block)? {
                if let Err(_) = self.event_tx.send(event).await {
                    tracing::error!("Failed to send chain event - receiver dropped");
                    return Err(ReorgError::Channel);
                }
            }
        }
        
        tracing::info!(
            "Processed missing chain in {:?}",
            fetch_start.elapsed()
        );
        
        Ok(())
    }
}
