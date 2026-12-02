use crate::{
    events::*,
    tree::{ForkArena, HeaderHash},
};
use alloy_consensus::BlockHeader;
use alloy_network::{BlockResponse, Network};
use alloy_provider::Provider;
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
    let genesis = provider
        .get_block_by_number(0u64.into())
        .await
        .map_err(|e| DetectorError::Provider(e.to_string()))?
        .ok_or(DetectorError::NoGenesis)?;

    let genesis_header = genesis.header().clone();

    let mut arena = ForkArena::new(genesis_header, lookback);

    let poller = provider
        .watch_blocks()
        .await
        .map_err(|e| DetectorError::WatchBlocks(e.to_string()))?;

    let mut stream = poller
        .into_stream()
        .flat_map(|hashes| futures::stream::iter(hashes.into_iter()));

    let mut pending_gaps = VecDeque::new();

    while let Some(block_hash) = stream.next().await {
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

        let header = block.header().clone();

        let (evt_opt, gaps) = arena.insert(header.clone());

        if let Some(evt) = evt_opt {
            let _ = event_tx.send(evt);
        }

        for gap in gaps {
            if !pending_gaps.contains(&gap) {
                pending_gaps.push_back(gap);
            }
        }

        if !pending_gaps.is_empty() {
            let mut futs = FuturesUnordered::new();

            for _ in 0..gap_batch {
                if let Some(hash) = pending_gaps.pop_front() {
                    let p = provider.clone();
                    futs.push(async move { p.get_block_by_hash(hash).await.ok().flatten() });
                }
            }

            while let Some(block_opt) = futs.next().await {
                if let Some(block) = block_opt {
                    let header = block.header().clone();
                    let (evt_opt, new_gaps) = arena.insert(header);

                    if let Some(evt) = evt_opt {
                        let _ = event_tx.send(evt);
                    }

                    for gap in new_gaps {
                        if !pending_gaps.contains(&gap) {
                            pending_gaps.push_back(gap);
                        }
                    }
                }
            }
        }

        arena.prune();
    }

    Ok(())
}
