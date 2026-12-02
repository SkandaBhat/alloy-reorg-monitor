use alloy_primitives::B256;
use tokio::sync::broadcast;

/// Streamed notifications from the detector.
#[derive(Clone, Debug)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum ChainEvent {
    /// A block extended the current best chain.
    NewBlock {
        /// Hash of the new block.
        hash: B256,
        /// Height of the new block.
        number: u64,
    },
    /// A block shares its parent with another block at the same height.
    Fork {
        /// Hash of the newly inserted block.
        new: B256,
        /// Hash of the block it competes with.
        competing: B256,
        /// Height of both competing blocks.
        number: u64,
    },
    /// A new branch replaced the previous best tip.
    Reorg {
        /// Longer of the two branches, counted in blocks and excluding the common ancestor.
        depth: usize,
        /// Hash of the previous best tip.
        old_tip: B256,
        /// Hash of the new best tip.
        new_tip: B256,
    },
}

pub type EventSender = broadcast::Sender<ChainEvent>;
pub type EventReceiver = broadcast::Receiver<ChainEvent>;

/// Obtain an event stream **only after** `spawn_reorg_monitor` is called.
pub trait ReorgExt {
    /// Returns a receiver for detector events, or [`None`] if the detector is not running.
    fn subscribe_reorgs(&self) -> Option<EventReceiver>;
}
