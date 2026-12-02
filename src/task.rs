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
#[cfg(feature = "ws")]
use alloy_transport::{RpcError, TransportErrorKind};
use futures::StreamExt;
use std::time::Duration;
use tokio::sync::watch;

pub(crate) async fn run_detector<P, N>(
    provider: P,
    event_tx: EventSender,
    lookback: usize,
    poll_interval: Duration,
    mut stop: watch::Receiver<bool>,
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

    #[cfg(feature = "ws")]
    if provider.client().pubsub_frontend().is_some() {
        match provider.subscribe_blocks().await {
            Ok(subscription) => {
                let mut stream = subscription.into_stream();
                loop {
                    tokio::select! {
                        biased;
                        _ = stop.changed() => return Ok(()),
                        next = stream.next() => {
                            match next {
                                Some(header) => {
                                    publish(&mut arena, header, &headers, lookback, &event_tx).await;
                                }
                                None => {
                                    if *stop.borrow() {
                                        return Ok(());
                                    }
                                    tracing::warn!(
                                        "block subscription ended, polling for new blocks"
                                    );
                                    break;
                                }
                            }
                        }
                    }
                }
            }
            Err(RpcError::Transport(TransportErrorKind::PubsubUnavailable)) => {}
            Err(error) => {
                tracing::error!("block subscription failed: {error}");
            }
        }
    }

    if *stop.borrow() {
        return Ok(());
    }

    let mut stream = provider
        .watch_blocks()
        .await
        .map_err(ReorgError::WatchBlocks)?
        .with_poll_interval(poll_interval)
        .into_stream()
        .flat_map(futures::stream::iter);

    loop {
        tokio::select! {
            biased;
            _ = stop.changed() => return Ok(()),
            next = stream.next() => {
                let Some(block_hash) = next else {
                    return Ok(());
                };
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
                publish(
                    &mut arena,
                    block.header().clone(),
                    &headers,
                    lookback,
                    &event_tx,
                )
                .await;
            }
        }
    }
}

async fn publish<P, N>(
    arena: &mut ForkArena<N::HeaderResponse>,
    header: N::HeaderResponse,
    headers: &gap::ProviderHeaders<P, N>,
    lookback: usize,
    event_tx: &EventSender,
) where
    P: Provider<N> + Clone + Send + 'static,
    N: Network + Send + Sync + 'static,
    N::HeaderResponse: BlockHeader + HeaderHash + Clone + Send + Sync,
{
    match gap::connect(arena, header, headers, lookback).await {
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
