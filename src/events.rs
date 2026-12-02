use alloy_primitives::B256;
use tokio::sync::broadcast;

/// Streamed notifications from the detector.
///
/// Match with a wildcard arm. A new variant can be added without a breaking change.
///
/// # Examples
///
/// ```
/// use alloy_primitives::B256;
/// use alloy_reorg_monitor::ChainEvent;
///
/// let event = ChainEvent::NewBlock {
///     hash: B256::ZERO,
///     number: 1,
/// };
/// match event {
///     ChainEvent::NewBlock { number, .. } => assert_eq!(number, 1),
///     ChainEvent::Fork { .. } => {}
///     ChainEvent::Reorg { .. } => {}
///     _ => {}
/// }
/// ```
#[derive(Clone, Debug)]
#[non_exhaustive]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum ChainEvent {
    /// Inserted block that was not reported as a [`Self::Fork`] or [`Self::Reorg`].
    NewBlock {
        /// Hash of the inserted block.
        hash: B256,
        /// Height of the inserted block.
        number: u64,
    },
    /// The parent's first other child is canonical, and this header is not.
    Fork {
        /// Hash of the newly inserted block.
        new: B256,
        /// Hash of that other child.
        competing: B256,
        /// Height of the newly inserted block.
        number: u64,
    },
    /// The inserted header was already canonical and its first other sibling was not.
    ///
    /// The arena checks that condition before it moves the best tip.
    /// The inserted header is not canonical yet, so this variant is not returned.
    Reorg {
        /// Longer of the two branches, counted in blocks and excluding the common ancestor.
        depth: usize,
        /// Hash of the competing sibling.
        old_tip: B256,
        /// Hash of the inserted block.
        new_tip: B256,
    },
}

pub(crate) type EventSender = broadcast::Sender<ChainEvent>;

/// [`tokio::sync::broadcast::Receiver`] of [`ChainEvent`] values.
///
/// [`crate::ReorgProvider::spawn_reorg_monitor`] and [`ReorgExt::subscribe_reorgs`] return this.
pub type EventReceiver = broadcast::Receiver<ChainEvent>;

/// Obtain an event stream **only after** `spawn_reorg_monitor` is called.
pub trait ReorgExt {
    /// Returns a receiver for detector events, or [`None`] if the detector has not been started.
    fn subscribe_reorgs(&self) -> Option<EventReceiver>;
}
