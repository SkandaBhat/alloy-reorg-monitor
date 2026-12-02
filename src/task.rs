use crate::{events::*, tree::{ForkArena, HeaderHash}};
use alloy_network::{Network, BlockResponse};
use alloy_provider::Provider;
use alloy_consensus::BlockHeader;
use futures::{stream::FuturesUnordered, StreamExt};
use std::collections::VecDeque;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum DetectorError {
    #[error("Provider error: {0}")]
    Provider(String),
    #[error("Genesis block not found")]
    NoGenesis,
    #[error("Failed to watch blocks: {0}")]
    WatchBlocks(String),
}

pub async fn run_detector<P, N>(
    provider: P,
    event_tx: EventSender,
    lookback: usize,
    gap_batch: usize,
) -> Result<(), DetectorError>
where
    P: Provider<N> + Clone + Send + 'static,
    N: Network + Send + Sync + 'static,
    N::HeaderResponse: BlockHeader + HeaderHash + Clone + Send + Sync,
{
    // Get genesis block
    let genesis = provider
        .get_block_by_number(0u64.into())
        .await
        .map_err(|e| DetectorError::Provider(e.to_string()))?
        .ok_or(DetectorError::NoGenesis)?;
    
    // Convert to header
    let genesis_header = genesis.header().clone();
    
    // Initialize arena
    let mut arena = ForkArena::new(genesis_header, lookback);
    
    // Create block watcher
    let poller = provider
        .watch_blocks()
        .await
        .map_err(|e| DetectorError::WatchBlocks(e.to_string()))?;
    
    let mut stream = poller.into_stream().flat_map(|hashes| {
        futures::stream::iter(hashes.into_iter())
    });
    
    // Track pending gaps
    let mut pending_gaps = VecDeque::new();
    
    // Main loop
    while let Some(block_hash) = stream.next().await {
        // Fetch the full block
        let block = match provider.get_block_by_hash(block_hash).await {
            Ok(Some(block)) => block,
            Ok(None) => {
                tracing::warn!("Block {} not found", block_hash);
                continue;
            }
            Err(e) => {
                tracing::error!("Error fetching block {}: {}", block_hash, e);
                continue;
            }
        };
        
        // Convert to header
        let header = block.header().clone();
        
        // Try to insert
        let (evt_opt, gaps) = arena.insert(header.clone());
        
        // Send event if any
        if let Some(evt) = evt_opt {
            let _ = event_tx.send(evt);
        }
        
        // Add new gaps to queue
        for gap in gaps {
            if !pending_gaps.contains(&gap) {
                pending_gaps.push_back(gap);
            }
        }
        
        // Process gaps in batches
        if !pending_gaps.is_empty() {
            let mut futs = FuturesUnordered::new();
            
            // Take up to gap_batch items
            for _ in 0..gap_batch {
                if let Some(hash) = pending_gaps.pop_front() {
                    let p = provider.clone();
                    futs.push(async move {
                        p.get_block_by_hash(hash).await.ok().flatten()
                    });
                }
            }
            
            // Process results
            while let Some(block_opt) = futs.next().await {
                if let Some(block) = block_opt {
                    let header = block.header().clone();
                    let (evt_opt, new_gaps) = arena.insert(header);
                    
                    if let Some(evt) = evt_opt {
                        let _ = event_tx.send(evt);
                    }
                    
                    // Add new gaps
                    for gap in new_gaps {
                        if !pending_gaps.contains(&gap) {
                            pending_gaps.push_back(gap);
                        }
                    }
                }
            }
        }
        
        // Prune old blocks
        arena.prune();
    }
    
    Ok(())
}