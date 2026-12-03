use crate::events::*;
use alloy_json_rpc::RpcRecv;
use alloy_network::Network;
use alloy_primitives::{Bytes, U64};
use alloy_provider::{
    EthCall, PendingTransactionBuilder, Provider, ProviderLayer, RootProvider, SendableTx,
};
use alloy_rpc_types::{eth::erc4337::TransactionConditional, FillTransaction};
use alloy_transport::TransportResult;
use std::{
    marker::PhantomData,
    sync::{Arc, Mutex, MutexGuard},
    time::Duration,
};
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
    /// Blocks of the canonical chain kept behind the best tip.
    ///
    /// Each kept block also retains one same-height sibling. Other side-chain blocks are dropped.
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

    /// Keeps `lookback` blocks of the canonical chain behind the best tip.
    ///
    /// Each kept block also retains one same-height sibling. Other side-chain blocks are dropped. Genesis is kept.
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

impl Drop for DetectorTask {
    fn drop(&mut self) {
        let _ = self.stop.send(true);
        self.handle.abort();
    }
}

enum Phase {
    Idle,
    Running {
        events: EventSender,
        task: DetectorTask,
    },
    Stopped,
}

struct Monitor {
    phase: Mutex<Phase>,
}

fn lock_phase(phase: &Mutex<Phase>) -> MutexGuard<'_, Phase> {
    phase
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Alloy provider that runs one reorg detector, shared by every clone.
///
/// A later [`Self::spawn_reorg_monitor`] on this provider or a clone returns another receiver for the same detector.
/// [`Self::shutdown`] on any clone stops it permanently. A later spawn returns [`crate::DetectorStopped`].
/// The detector also stops when the last clone is dropped.
pub struct ReorgProvider<P, N: Network> {
    inner: P,
    cfg: ReorgCfg,
    monitor: Arc<Monitor>,
    _pd: PhantomData<N>,
}

impl<P: Clone, N: Network> Clone for ReorgProvider<P, N> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            cfg: self.cfg.clone(),
            monitor: Arc::clone(&self.monitor),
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
            monitor: Arc::new(Monitor {
                phase: Mutex::new(Phase::Idle),
            }),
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
    /// Returns a receiver for this provider's detector.
    ///
    /// The first call starts the detector and returns [`Ok`].
    /// A later call on this provider or a clone returns [`Ok`] with another receiver for that same detector.
    /// [`Self::shutdown`] stops the detector permanently. A task that has already finished is stopped too.
    /// A later call then returns [`Err`] with [`crate::DetectorStopped`] and does not start another detector.
    /// Apply `ReorgLayer::layer` again when you want a new detector.
    ///
    /// A provider whose client has a pubsub frontend is followed with `subscribe_blocks`.
    /// Other providers are polled with `watch_blocks` at [`ReorgLayer::poll_interval`].
    /// Alloy's WebSocket transport reconnects and resubscribes while its retries last.
    /// The subscription stream stays open across those reconnects.
    /// When the stream ends, the detector emits [`ChainEvent::FeedEnded`] and stops.
    /// It does not call `watch_blocks` on that client.
    /// [`Self::shutdown`] on this provider or any clone stops the task and does not start polling.
    /// Dropping one clone leaves the task running. Dropping the last clone stops it.
    /// Shutdown and the last drop do not emit [`ChainEvent::FeedEnded`].
    /// A receiver you already hold then ends with [`tokio::sync::broadcast::error::RecvError::Closed`].
    pub fn spawn_reorg_monitor(&self) -> Result<EventReceiver, crate::DetectorStopped> {
        let mut phase = lock_phase(&self.monitor.phase);
        match &mut *phase {
            Phase::Stopped => return Err(crate::DetectorStopped),
            Phase::Running { task, .. } if task.handle.is_finished() => {
                return Err(crate::DetectorStopped);
            }
            Phase::Running { events, .. } => return Ok(events.subscribe()),
            Phase::Idle => {}
        }

        let (events, _) = tokio::sync::broadcast::channel(self.cfg.channel_capacity);
        let (stop, stop_rx) = watch::channel(false);
        let tx = events.clone();
        let inner = self.inner.clone();
        let lookback = self.cfg.lookback;
        let poll_interval = self.cfg.poll_interval;
        let handle = tokio::spawn(async move {
            if let Err(error) =
                crate::task::run_detector(inner, tx, lookback, poll_interval, stop_rx).await
            {
                tracing::error!("Reorg detector error: {error}");
            }
        });
        let receiver = events.subscribe();
        *phase = Phase::Running {
            events,
            task: DetectorTask { handle, stop },
        };
        Ok(receiver)
    }
}

impl<P, N: Network> ReorgProvider<P, N> {
    /// Stops the detector for the rest of this provider's life.
    ///
    /// Any clone can call this. The task does not start polling, and it does not emit [`ChainEvent::FeedEnded`].
    /// A receiver you already hold ends with [`tokio::sync::broadcast::error::RecvError::Closed`].
    /// A later [`Self::spawn_reorg_monitor`] returns [`crate::DetectorStopped`], including when this is called before the first spawn.
    /// Dropping one clone leaves the detector running. Dropping the last clone stops it the same way.
    pub fn shutdown(&self) {
        let mut phase = lock_phase(&self.monitor.phase);
        *phase = Phase::Stopped;
    }
}

impl<P, N> ReorgExt for ReorgProvider<P, N>
where
    P: Provider<N>,
    N: Network,
{
    fn subscribe_reorgs(&self) -> Option<EventReceiver> {
        let phase = lock_phase(&self.monitor.phase);
        match &*phase {
            Phase::Running { events, task } if !task.handle.is_finished() => {
                Some(events.subscribe())
            }
            _ => None,
        }
    }
}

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

    // Default `Provider` bodies call `root()` and skip overrides on `inner`.

    async fn send_raw_transaction(
        &self,
        encoded_tx: &[u8],
    ) -> TransportResult<PendingTransactionBuilder<N>> {
        self.inner.send_raw_transaction(encoded_tx).await
    }

    async fn send_raw_transaction_sync(
        &self,
        encoded_tx: &[u8],
    ) -> TransportResult<N::ReceiptResponse> {
        self.inner.send_raw_transaction_sync(encoded_tx).await
    }

    async fn send_raw_transaction_conditional(
        &self,
        encoded_tx: &[u8],
        conditional: TransactionConditional,
    ) -> TransportResult<PendingTransactionBuilder<N>> {
        self.inner
            .send_raw_transaction_conditional(encoded_tx, conditional)
            .await
    }

    async fn send_transaction_internal(
        &self,
        tx: SendableTx<N>,
    ) -> TransportResult<PendingTransactionBuilder<N>> {
        self.inner.send_transaction_internal(tx).await
    }

    async fn send_transaction_sync_internal(
        &self,
        tx: SendableTx<N>,
    ) -> TransportResult<N::ReceiptResponse> {
        self.inner.send_transaction_sync_internal(tx).await
    }

    async fn sign_transaction(&self, tx: N::TransactionRequest) -> TransportResult<Bytes> {
        self.inner.sign_transaction(tx).await
    }

    async fn fill_transaction(
        &self,
        tx: N::TransactionRequest,
    ) -> TransportResult<FillTransaction<N::TxEnvelope>>
    where
        N::TxEnvelope: RpcRecv,
    {
        self.inner.fill_transaction(tx).await
    }

    async fn fill_and_sign_transaction(
        &self,
        tx: N::TransactionRequest,
    ) -> TransportResult<N::TxEnvelope> {
        self.inner.fill_and_sign_transaction(tx).await
    }

    fn transaction_request(&self) -> N::TransactionRequest {
        self.inner.transaction_request()
    }

    fn call(&self, tx: N::TransactionRequest) -> EthCall<N, Bytes> {
        self.inner.call(tx)
    }

    fn estimate_gas(&self, tx: N::TransactionRequest) -> EthCall<N, U64, u64> {
        self.inner.estimate_gas(tx)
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
