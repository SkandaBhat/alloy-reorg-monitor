//! # alloy-reorg-monitor
//!
//! Tower provider layer that emits [`ChainEvent`] values for a new header whose parent is already known.
//!
//! Build a [`ReorgLayer`], apply it to an Alloy provider, and call
//! [`ReorgProvider::spawn_reorg_monitor`]. That call returns an [`EventReceiver`].
//! Detector failures are [`ReorgError`] values. The monitor logs them and does not return them.

#![warn(missing_docs)]
#![forbid(unsafe_code)]

mod error;
mod events;
mod layer;
mod task;
mod tree;

pub use error::ReorgError;
pub use events::{ChainEvent, EventReceiver, ReorgExt};
pub use layer::{ReorgLayer, ReorgProvider};
pub use tree::HeaderHash;
