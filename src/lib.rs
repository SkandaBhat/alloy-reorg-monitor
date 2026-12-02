//! # alloy-reorg-monitor
//!
//! Tower provider layer that emits [`ChainEvent`] values for a header whose parent is already known.
//!
//! The canonical tip is the latest head the provider reported.
//! Extending that tip emits [`ChainEvent::NewBlock`].
//! A sibling that does not become the tip emits [`ChainEvent::Fork`].
//! A head on another branch emits [`ChainEvent::Reorg`], including a head that is shorter or the same height.
//! A head on an ancestor of the tip emits [`ChainEvent::Reorg`] with an empty new chain.
//! Seeing the current tip again emits nothing.
//! Seeing any other stored hash emits nothing, unless that report is the provider head.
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
