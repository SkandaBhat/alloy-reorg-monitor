use crate::{
    error::ReorgError,
    events::*,
    tree::{
        gap::{self, GapOutcome},
        ForkArena, HeaderHash,
    },
};
use alloy_consensus::BlockHeader;
use alloy_network::{BlockResponse, Network};
use alloy_provider::Provider;
use futures::StreamExt;

pub(crate) async fn run_detector<P, N>(
    provider: P,
    event_tx: EventSender,
    lookback: usize,
) -> Result<(), ReorgError>
where
    P: Provider<N> + Clone + Send + 'static,
    N: Network + Send + Sync + 'static,
    N::HeaderResponse: BlockHeader + HeaderHash + Clone + Send + Sync,
{
    let genesis = provider
        .get_block_by_number(0u64.into())
        .await
        .map_err(ReorgError::Provider)?
        .ok_or(ReorgError::NoGenesis)?;

    let genesis_header = genesis.header().clone();

    let mut arena = ForkArena::new(genesis_header, lookback);
    let headers = gap::ProviderHeaders::new(provider.clone());

    let poller = provider
        .watch_blocks()
        .await
        .map_err(ReorgError::WatchBlocks)?;

    let mut stream = poller
        .into_stream()
        .flat_map(|hashes| futures::stream::iter(hashes.into_iter()));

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
        match gap::connect(&mut arena, header, &headers, lookback).await {
            Ok(GapOutcome::Connected { events }) => {
                for event in events {
                    let _ = event_tx.send(event);
                }
            }
            Ok(GapOutcome::Reseeded { error, event }) => {
                let _ = event_tx.send(event);
                tracing::error!("{error}");
            }
            Err(error) => {
                tracing::error!("{error}");
            }
        }

        arena.prune();
    }

    Ok(())
}
