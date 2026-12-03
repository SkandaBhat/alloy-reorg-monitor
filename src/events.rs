use alloy_primitives::B256;
use tokio::sync::broadcast;

/// Notifications from the reorg detector.
///
/// The canonical tip is the latest head the provider reported. A header that is not that head
/// moves the tip only when it extends the tip, or when its number is higher. At equal height the
/// first header stays the tip until the provider reports the other one as its head. Extending a
/// non-canonical branch emits nothing when that header does not compete with a canonical sibling.
/// Seeing the same hash again emits nothing.
///
/// Match with a wildcard arm. A variant can be added without a breaking change.
#[derive(Clone, Debug)]
#[non_exhaustive]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum ChainEvent {
    /// The tip advanced along the same branch.
    NewBlock {
        /// Block hash.
        hash: B256,
        /// Block height.
        number: u64,
    },
    /// The parent already has a canonical child, and this header did not become the tip.
    ///
    /// `competing` is that child.
    Fork {
        /// Hash of the new header.
        new: B256,
        /// Hash of the parent's canonical child.
        competing: B256,
        /// Height of the new header.
        number: u64,
    },
    /// The tip moved, and the new tip does not extend the previous tip.
    ///
    /// A shorter head and a same-height head count. `new_chain` is empty when the new tip is
    /// `ancestor`. Both chains list only headers still in the tree, oldest first. `depth` is
    /// `old_chain.len()`. `ancestor` is the newest shared header still stored. After pruning
    /// drops that header, `ancestor` is the parent hash still named by the oldest retained
    /// header on each side.
    Reorg {
        /// `old_chain.len()`.
        depth: usize,
        /// Previous canonical tip.
        old_tip: B256,
        /// Canonical tip after the switch.
        new_tip: B256,
        /// Shared header, or its parent hash once pruning has dropped the header.
        ancestor: B256,
        /// Removed canonical hashes still stored, oldest first, through `old_tip`.
        old_chain: Vec<B256>,
        /// Hashes that became canonical and are still stored, oldest first, through `new_tip`.
        new_chain: Vec<B256>,
    },
    /// The parent walk hit the lookback bound with no stored ancestor.
    ///
    /// The tree is replaced by `new_tip` and the detector keeps running. The floor is
    /// `number.saturating_sub(lookback as u64)`. The walk reseeds when the header at that floor
    /// has no stored parent, when a fetched header is below the floor, or after `lookback`
    /// fetches find no stored parent. The detector logs [`crate::ReorgError::DeepReorg`]. The
    /// next header that extends `new_tip` is [`Self::NewBlock`].
    DeepReorg {
        /// Tip before the tree was replaced.
        old_tip: B256,
        /// Provider head that replaced the tree.
        new_tip: B256,
        /// Height of `new_tip`.
        number: u64,
        /// Parent fetches allowed, and headers kept behind a tip.
        lookback: usize,
    },
    /// The block subscription ended and the detector stopped.
    ///
    /// Alloy reconnects and resubscribes while retries remain. This variant is emitted when that
    /// stream ends. The detector does not call `watch_blocks`. [`crate::ReorgProvider::shutdown`]
    /// and dropping the last clone stop the task without this variant. A receiver you already
    /// hold then ends with [`tokio::sync::broadcast::error::RecvError::Closed`].
    FeedEnded,
}

pub(crate) type EventSender = broadcast::Sender<ChainEvent>;

/// [`tokio::sync::broadcast::Receiver`] of [`ChainEvent`] values.
pub type EventReceiver = broadcast::Receiver<ChainEvent>;

/// Another receiver for a detector that was already started.
pub trait ReorgExt {
    /// A receiver while the detector is running.
    ///
    /// [`None`] before the first [`crate::ReorgProvider::spawn_reorg_monitor`], and after it has stopped.
    fn subscribe_reorgs(&self) -> Option<EventReceiver>;
}
