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
/// | Shared parent was pruned, and the retained headers still name it | [`Reorg`](Self::Reorg), and `ancestor` is that parent hash |
/// | Parent walk finds no stored ancestor inside the lookback bound | [`DeepReorg`](Self::DeepReorg) |
/// | Block subscription ends after the transport stops reconnecting | [`FeedEnded`](Self::FeedEnded) |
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
    /// `new_tip` is the provider head when that report moved the tip.
    /// A head shorter than `old_tip` still becomes `new_tip`.
    /// A gap-filled ancestor with a higher number can move the tip before that head is inserted.
    /// The head then emits [`NewBlock`](Self::NewBlock) when it extends the new tip.
    /// `new_chain` ends at `new_tip`.
    ///
    /// `new_chain` is empty when the new tip is `ancestor`.
    /// Both chains list only headers still in the tree.
    /// `depth` is `old_chain.len()`, so headers already dropped by pruning are not counted.
    Reorg {
        /// Canonical blocks removed. This is `old_chain.len()`.
        depth: usize,
        /// Previous canonical tip.
        old_tip: B256,
        /// Canonical tip after the switch.
        new_tip: B256,
        /// Newest shared block the retained headers can name.
        ///
        /// This is that block's hash while it is stored.
        /// After pruning drops it, this is the parent hash on the oldest retained header of each side.
        /// Reporting that pruned block as the head uses its own hash, and `new_chain` is empty.
        /// A fork below that pruned parent names the deepest stored header both sides still reach.
        ancestor: B256,
        /// Removed canonical hashes still in the tree, oldest first, through `old_tip`.
        ///
        /// The first hash is the child of `ancestor` when that child is still stored.
        old_chain: Vec<B256>,
        /// Hashes that became canonical and are still in the tree, oldest first, through `new_tip`.
        ///
        /// Empty when the new tip is `ancestor`.
        new_chain: Vec<B256>,
    },
    /// The parent walk reached the lookback bound without a stored ancestor.
    ///
    /// The detector replaced the tree with `new_tip` and kept running.
    /// `old_tip` is the canonical tip from before that replacement.
    /// The floor is `number.saturating_sub(lookback as u64)`.
    /// The walk fetches a header at that height and connects when its parent is stored.
    /// It reseeds when that parent is missing, when a fetched header is below the floor, or after `lookback` fetches with no stored parent.
    ///
    /// The same failure is [`crate::ReorgError::DeepReorg`], which the detector logs.
    /// `ancestor` and the two chains are not known, so this is not [`Self::Reorg`].
    /// The next header that extends `new_tip` emits [`NewBlock`](Self::NewBlock).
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
    /// The block subscription ended and the detector stopped.
    ///
    /// Alloy's WebSocket transport reconnects and sends `eth_subscribe` again
    /// while retries remain. This event is emitted when that stream ends.
    /// The stream ends when those retries are exhausted, or when a non-retryable
    /// transport error aborts them. The detector does not call `watch_blocks`.
    /// Requests on that client fail after the pubsub service stops.
    /// [`crate::ReorgProvider::shutdown`] on any clone aborts the task and does not emit this event.
    /// Dropping the last clone does the same.
    /// A receiver you already hold then ends with [`tokio::sync::broadcast::error::RecvError::Closed`].
    FeedEnded,
}

pub(crate) type EventSender = broadcast::Sender<ChainEvent>;

/// [`tokio::sync::broadcast::Receiver`] of [`ChainEvent`] values.
///
/// [`crate::ReorgProvider::spawn_reorg_monitor`] returns this.
/// [`ReorgExt::subscribe_reorgs`] returns [`Option<EventReceiver>`].
pub type EventReceiver = broadcast::Receiver<ChainEvent>;

/// Another receiver for a detector that was already started.
pub trait ReorgExt {
    /// Returns a receiver while the detector is running.
    /// Returns [`None`] before the first [`crate::ReorgProvider::spawn_reorg_monitor`], and after the detector has stopped.
    fn subscribe_reorgs(&self) -> Option<EventReceiver>;
}
