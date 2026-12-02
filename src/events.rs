use alloy_primitives::B256;
use tokio::sync::broadcast;

/// Streamed notifications from the detector.
#[derive(Clone, Debug)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum ChainEvent {
    NewBlock {
        hash: B256,
        number: u64,
    },
    Fork {
        new: B256,
        competing: B256,
        number: u64,
    },
    Reorg {
        depth: usize,
        old_tip: B256,
        new_tip: B256,
    },
}

pub type EventSender = broadcast::Sender<ChainEvent>;
pub type EventReceiver = broadcast::Receiver<ChainEvent>;

/// Obtain an event stream **only after** `spawn_reorg_monitor` is called.
pub trait ReorgExt {
    fn subscribe_reorgs(&self) -> Option<EventReceiver>;
}
