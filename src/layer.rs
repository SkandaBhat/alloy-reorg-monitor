use crate::events::*;
use alloy_network::Network;
use alloy_provider::{Provider, ProviderLayer, RootProvider};
use once_cell::sync::OnceCell;
use std::marker::PhantomData;
use tokio::task::JoinHandle;

/// Settings for the reorg detector layered onto an Alloy provider.
///
/// Build one with [`Self::new`] and the setters. A new setting can be added later without a breaking change.
///
/// # Examples
///
/// ```
/// use alloy_reorg_monitor::ReorgLayer;
///
/// let layer = ReorgLayer::new()
///     .lookback(128)
///     .channel_capacity(32)
///     .gap_batch(4);
/// let _ = layer;
/// ```
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct ReorgLayer {
    /// Number of headers kept behind the best tip.
    lookback: usize,
    /// Capacity of the [`ChainEvent`] broadcast channel.
    channel_capacity: usize,
    /// `0` skips parent fetches. A positive value does not cap the lookback walk.
    gap_batch: usize,
}

impl ReorgLayer {
    /// Returns a layer that keeps 256 headers, buffers 64 events, and sets `gap_batch` to 8.
    pub fn new() -> Self {
        Self {
            lookback: 256,
            channel_capacity: 64,
            gap_batch: 8,
        }
    }

    /// Keeps `lookback` headers behind the best tip.
    pub fn lookback(mut self, lookback: usize) -> Self {
        self.lookback = lookback;
        self
    }

    /// Sets the [`ChainEvent`] broadcast channel capacity to `capacity`.
    pub fn channel_capacity(mut self, capacity: usize) -> Self {
        self.channel_capacity = capacity;
        self
    }

    /// `0` fetches no parents. A positive value does not shorten the lookback walk, because each parent hash comes from the previous header.
    pub fn gap_batch(mut self, batch: usize) -> Self {
        self.gap_batch = batch;
        self
    }
}

impl Default for ReorgLayer {
    fn default() -> Self {
        Self::new()
    }
}

#[derive(Clone)]
struct ReorgCfg {
    lookback: usize,
    channel_capacity: usize,
    gap_batch: usize,
}

/// Alloy provider that can run the reorg detector.
///
/// [`Self::spawn_reorg_monitor`] starts the detector on the first call.
/// [`ReorgExt::subscribe_reorgs`] attaches another receiver after that.
pub struct ReorgProvider<P, N: Network> {
    inner: P,
    cfg: ReorgCfg,
    event_tx: OnceCell<EventSender>,
    handle: OnceCell<JoinHandle<()>>,
    _pd: PhantomData<N>,
}

impl<P: Clone, N: Network> Clone for ReorgProvider<P, N> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            cfg: self.cfg.clone(),
            event_tx: self.event_tx.clone(),
            handle: OnceCell::new(), // Don't clone the handle
            _pd: PhantomData,
        }
    }
}

impl<P, N> ProviderLayer<P, N> for ReorgLayer
where
    P: Provider<N> + Clone + Send + 'static,
    N: Network + Send + Sync + 'static,
    N::HeaderResponse: alloy_consensus::BlockHeader + crate::tree::HeaderHash + Clone + Send + Sync,
{
    type Provider = ReorgProvider<P, N>;

    fn layer(&self, inner: P) -> Self::Provider {
        ReorgProvider {
            inner,
            cfg: ReorgCfg {
                lookback: self.lookback,
                channel_capacity: self.channel_capacity,
                gap_batch: self.gap_batch,
            },
            event_tx: OnceCell::new(),
            handle: OnceCell::new(),
            _pd: PhantomData,
        }
    }
}

impl<P, N> ReorgProvider<P, N>
where
    P: Provider<N> + Clone + Send + 'static,
    N: Network + Send + Sync + 'static,
    N::HeaderResponse: alloy_consensus::BlockHeader + crate::tree::HeaderHash + Clone + Send + Sync,
{
    /// Spawn detector exactly once; subsequent calls just clone a receiver.
    pub fn spawn_reorg_monitor(&self) -> EventReceiver {
        let tx = self.event_tx.get_or_init(|| {
            let (tx, _) = tokio::sync::broadcast::channel(self.cfg.channel_capacity);
            tx
        });

        self.handle.get_or_init(|| {
            let prov = self.inner.clone();
            let cfg = self.cfg.clone();
            let tx_c = tx.clone();
            tokio::spawn(async move {
                if let Err(e) =
                    crate::task::run_detector(prov, tx_c, cfg.lookback, cfg.gap_batch).await
                {
                    tracing::error!("Reorg detector error: {}", e);
                }
            })
        });

        tx.subscribe()
    }
}

impl<P, N> ReorgExt for ReorgProvider<P, N>
where
    P: Provider<N>,
    N: Network,
{
    fn subscribe_reorgs(&self) -> Option<EventReceiver> {
        self.event_tx.get().map(|tx| tx.subscribe())
    }
}

// Minimal Provider<N> implementation
#[cfg_attr(target_family = "wasm", async_trait::async_trait(?Send))]
#[cfg_attr(not(target_family = "wasm"), async_trait::async_trait)]
impl<P, N> Provider<N> for ReorgProvider<P, N>
where
    P: Provider<N>,
    N: Network,
{
    #[inline(always)]
    fn root(&self) -> &RootProvider<N> {
        self.inner.root()
    }
}

#[cfg(test)]
mod tests {
    use super::ReorgLayer;

    #[test]
    fn new_stores_the_defaults() {
        let layer = ReorgLayer::new();
        assert_eq!(layer.lookback, 256);
        assert_eq!(layer.channel_capacity, 64);
        assert_eq!(layer.gap_batch, 8);

        let default = ReorgLayer::default();
        assert_eq!(default.lookback, 256);
        assert_eq!(default.channel_capacity, 64);
        assert_eq!(default.gap_batch, 8);
    }

    #[test]
    fn setters_store_the_values_passed_in() {
        let layer = ReorgLayer::new()
            .lookback(11)
            .channel_capacity(22)
            .gap_batch(33);
        assert_eq!(layer.lookback, 11);
        assert_eq!(layer.channel_capacity, 22);
        assert_eq!(layer.gap_batch, 33);
    }
}
