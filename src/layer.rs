use crate::events::*;
use alloy_network::Network;
use alloy_provider::{Provider, ProviderLayer, RootProvider};
use std::{marker::PhantomData, sync::OnceLock, time::Duration};
use tokio::{sync::watch, task::JoinHandle};

/// Settings for the reorg detector layered onto an Alloy provider.
///
/// Build one with [`Self::new`] and the setters. A new setting can be added later without a breaking change.
///
/// # Examples
///
/// ```
/// use std::time::Duration;
/// use alloy_reorg_monitor::ReorgLayer;
///
/// let layer = ReorgLayer::new()
///     .lookback(128)
///     .channel_capacity(32)
///     .poll_interval(Duration::from_secs(1));
/// let _ = layer;
/// ```
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct ReorgLayer {
    /// Number of headers kept behind the best tip.
    lookback: usize,
    /// Capacity of the [`ChainEvent`] broadcast channel.
    channel_capacity: usize,
    poll_interval: Duration,
}

impl ReorgLayer {
    /// Returns a layer that keeps 256 headers, buffers 64 events, and polls every 1 second.
    pub fn new() -> Self {
        Self {
            lookback: 256,
            channel_capacity: 64,
            poll_interval: Duration::from_secs(1),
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

    /// Sets how often `watch_blocks` polls.
    ///
    /// The default is 1 second. A live `subscribe_blocks` subscription does not use this interval.
    pub fn poll_interval(mut self, poll_interval: Duration) -> Self {
        self.poll_interval = poll_interval;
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
    poll_interval: Duration,
}

struct DetectorTask {
    handle: JoinHandle<()>,
    stop: watch::Sender<bool>,
}

/// Alloy provider that can run the reorg detector.
///
/// [`Self::spawn_reorg_monitor`] starts the detector on the first call.
/// [`ReorgExt::subscribe_reorgs`] attaches another receiver after that.
pub struct ReorgProvider<P, N: Network> {
    inner: P,
    cfg: ReorgCfg,
    event_tx: OnceLock<EventSender>,
    task: OnceLock<DetectorTask>,
    _pd: PhantomData<N>,
}

impl<P: Clone, N: Network> Clone for ReorgProvider<P, N> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            cfg: self.cfg.clone(),
            event_tx: self.event_tx.clone(),
            task: OnceLock::new(),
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
                poll_interval: self.poll_interval,
            },
            event_tx: OnceLock::new(),
            task: OnceLock::new(),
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
    /// Starts the detector on the first call on this value and returns a receiver.
    /// Later calls on this value return another receiver for the same detector.
    ///
    /// A clone does not share the running task. Calling this method on a clone starts another detector.
    /// When the clone was taken after the first call, both detectors send on the same channel.
    ///
    /// A provider whose client has a pubsub frontend is followed with `subscribe_blocks`.
    /// Other providers are polled with `watch_blocks` at [`ReorgLayer::poll_interval`].
    /// Alloy's WebSocket transport reconnects and resubscribes while its retries last.
    /// The subscription stream stays open across those reconnects.
    /// When the stream ends, the detector emits [`ChainEvent::FeedEnded`] and stops.
    /// It does not call `watch_blocks` on that client.
    /// [`Self::shutdown`] and dropping this provider stop the task and do not start polling.
    pub fn spawn_reorg_monitor(&self) -> EventReceiver {
        let tx = self.event_tx.get_or_init(|| {
            let (tx, _) = tokio::sync::broadcast::channel(self.cfg.channel_capacity);
            tx
        });

        self.task.get_or_init(|| {
            let (stop_tx, stop_rx) = watch::channel(false);
            let prov = self.inner.clone();
            let cfg = self.cfg.clone();
            let tx_c = tx.clone();
            let handle = tokio::spawn(async move {
                if let Err(e) =
                    crate::task::run_detector(prov, tx_c, cfg.lookback, cfg.poll_interval, stop_rx)
                        .await
                {
                    tracing::error!("Reorg detector error: {}", e);
                }
            });
            DetectorTask {
                handle,
                stop: stop_tx,
            }
        });

        tx.subscribe()
    }
}

impl<P, N: Network> ReorgProvider<P, N> {
    /// Stops the detector started by [`Self::spawn_reorg_monitor`].
    ///
    /// The provider that called `spawn_reorg_monitor` owns the task. This sets that task's stop
    /// flag, then aborts it. The task does not start polling. Dropping that provider does the
    /// same. A clone does not own the task, so dropping a clone leaves the detector running.
    pub fn shutdown(&self) {
        let Some(task) = self.task.get() else {
            return;
        };
        let _ = task.stop.send(true);
        task.handle.abort();
    }
}

impl<P, N: Network> Drop for ReorgProvider<P, N> {
    fn drop(&mut self) {
        self.shutdown();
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
    use std::time::Duration;

    #[test]
    fn new_stores_the_defaults() {
        let layer = ReorgLayer::new();
        assert_eq!(layer.lookback, 256);
        assert_eq!(layer.channel_capacity, 64);
        assert_eq!(layer.poll_interval, Duration::from_secs(1));

        let default = ReorgLayer::default();
        assert_eq!(default.lookback, 256);
        assert_eq!(default.channel_capacity, 64);
        assert_eq!(default.poll_interval, Duration::from_secs(1));
    }

    #[test]
    fn setters_store_the_values_passed_in() {
        let layer = ReorgLayer::new()
            .lookback(11)
            .channel_capacity(22)
            .poll_interval(Duration::from_millis(33));
        assert_eq!(layer.lookback, 11);
        assert_eq!(layer.channel_capacity, 22);
        assert_eq!(layer.poll_interval, Duration::from_millis(33));
    }
}
