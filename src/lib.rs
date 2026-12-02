//! # alloy-reorg-monitor
//!
//! Tower provider layer that emits [`ChainEvent`] values for a new header whose parent is already known.

#![warn(missing_docs)]
#![forbid(unsafe_code)]

mod events;
mod layer;
mod task;
mod tree;

pub use events::{ChainEvent, ReorgExt};
pub use layer::{ReorgLayer, ReorgProvider};
pub use tree::HeaderHash;
