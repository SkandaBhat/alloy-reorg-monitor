use alloy_primitives::B256;
use tokio::sync::broadcast;

/// Streamed notifications from the detector.
///
/// The canonical tip is the latest head the provider reported.
/// A block that is not that head moves the tip only when it extends the tip, or when its number is strictly higher.
/// Equal height keeps the first block that reached that height, unless the provider reports the other block as its head.
///
/// | Situation | Event |
/// | --- | --- |
/// | Header extends the canonical tip | [`NewBlock`](Self::NewBlock) |
/// | Parent already has a canonical child, and the tip stays | [`Fork`](Self::Fork) |
/// | Tip moves to another branch, including a shorter or same-height provider head | [`Reorg`](Self::Reorg) |
/// | Provider head is an ancestor of the tip | [`Reorg`](Self::Reorg), and `new_chain` is empty |
/// | Parent walk reaches the lookback floor with no stored ancestor | [`DeepReorg`](Self::DeepReorg) |
/// | Same hash seen again while it is already the tip, or a duplicate that is not a head report | no event |
///
/// A block that only grows a non-canonical branch, and does not compete with a canonical sibling, emits nothing.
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
///     ChainEvent::DeepReorg { .. } => {}
///     _ => {}
/// }
/// ```
#[derive(Clone, Debug)]
#[non_exhaustive]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum ChainEvent {
    /// The canonical tip advanced along the same branch to this header.
    NewBlock {
        /// Hash of the inserted block.
        hash: B256,
        /// Height of the inserted block.
        number: u64,
    },
    /// This header's parent already has a canonical child, and this header did not become the tip.
    ///
    /// `competing` is that canonical child.
    Fork {
        /// Hash of the newly inserted block.
        new: B256,
        /// Hash of the parent's canonical child.
        competing: B256,
        /// Height of the newly inserted block.
        number: u64,
    },
    /// The canonical tip changed, and the new tip does not extend the previous tip.
    ///
    /// `new_chain` is empty when the new tip is `ancestor`.
    Reorg {
        /// Canonical blocks removed. This is `old_chain.len()`.
        depth: usize,
        /// Previous canonical tip.
        old_tip: B256,
        /// Canonical tip after the switch.
        new_tip: B256,
        /// Last block shared by the previous tip and the new tip.
        ///
        /// When that block has been pruned, this is the parent hash of the oldest retained block on each side.
        /// If the provider reports that block again, this is its hash.
        ancestor: B256,
        /// Removed canonical hashes, from the child of `ancestor` through `old_tip`.
        old_chain: Vec<B256>,
        /// Hashes that became canonical, from the child of `ancestor` through `new_tip`.
        ///
        /// Empty when the new tip is `ancestor`.
        new_chain: Vec<B256>,
    },
    /// The parent walk reached the lookback floor without a stored ancestor.
    ///
    /// The detector replaced the tree with `new_tip` and kept running.
    /// `old_tip` is the canonical tip from before that replacement.
    /// The floor is `number.saturating_sub(lookback as u64)`.
    /// A header at that height is inside the window. One header below it is outside.
    ///
    /// The same failure is [`crate::ReorgError::DeepReorg`], which the detector logs.
    /// `ancestor` and the two chains are not known, so this is not [`Self::Reorg`].
    DeepReorg {
        /// Canonical tip before the tree was replaced.
        old_tip: B256,
        /// Provider head that replaced the tree.
        new_tip: B256,
        /// Height of `new_tip`.
        number: u64,
        /// Missing parents the walk may fetch, and the number of headers kept behind a tip.
        lookback: usize,
    },
}

pub(crate) type EventSender = broadcast::Sender<ChainEvent>;

/// [`tokio::sync::broadcast::Receiver`] of [`ChainEvent`] values.
///
/// [`crate::ReorgProvider::spawn_reorg_monitor`] returns this.
/// [`ReorgExt::subscribe_reorgs`] returns [`Option<EventReceiver>`].
pub type EventReceiver = broadcast::Receiver<ChainEvent>;

/// Obtain an event stream **only after** `spawn_reorg_monitor` is called.
pub trait ReorgExt {
    /// Returns a receiver for detector events, or [`None`] if the detector has not been started.
    fn subscribe_reorgs(&self) -> Option<EventReceiver>;
}
