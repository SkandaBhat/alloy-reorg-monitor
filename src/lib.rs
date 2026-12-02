//! # alloy-reorg-monitor
//!
//! Tower provider layer that emits [`ChainEvent`] values for a header whose parent is already known.
//!
//! The canonical tip is the latest head the provider reported.
//! Extending that tip emits [`ChainEvent::NewBlock`].
//! A sibling that does not become the tip emits [`ChainEvent::Fork`].
//! A head on another branch emits [`ChainEvent::Reorg`], including a head that is shorter or the same height.
//! The detector adopts that head as soon as the provider reports it.
//! `new_chain` lists the headers that are canonical with that head, and it ends at the head.
//! A later header that extends the new tip emits [`ChainEvent::NewBlock`].
//! A head on an ancestor of the tip emits [`ChainEvent::Reorg`] with an empty new chain.
//! After pruning drops the shared parent, that reorg still names the parent's hash.
//! The two chains list only headers the tree still holds.
//! Seeing the current tip again emits nothing.
//! Seeing any other stored hash emits nothing, unless that report is the provider head.
//!
//! When the head's parent is not stored, the detector walks parent hashes with
//! `get_block_by_hash` and inserts those headers oldest-first.
//! The walk stops at a stored parent, or after `lookback` missing parents.
//! Each parent hash comes from the previous header, so the requests are serial.
//! A header at `head.number.saturating_sub(lookback)` is inside that window.
//! One header below it, with no stored ancestor, is [`ReorgError::DeepReorg`].
//! The monitor logs that error, emits [`ChainEvent::DeepReorg`], reseeds the tree from the head, and keeps running.
//! A running monitor emits that event when it has pruned the shared ancestor and the walk cannot reach a stored header inside the window.
//! The next header that extends the reseeded tip emits [`ChainEvent::NewBlock`].
//! A provider timeout during the walk is [`ReorgError::Provider`]. The tree is left unchanged.
//!
//! Build a [`ReorgLayer`], apply it to an Alloy provider, and call
//! [`ReorgProvider::spawn_reorg_monitor`]. That call returns an [`EventReceiver`].
//! Detector failures are [`ReorgError`] values. The monitor logs them and does not return them.
//!
//! The detector follows new heads with `subscribe_blocks` when the provider client
//! exposes a pubsub frontend. Otherwise it polls with `watch_blocks` at
//! [`ReorgLayer::poll_interval`]. A live subscription ignores that interval.
//! Alloy's WebSocket transport reconnects and sends `eth_subscribe` again while
//! its retries remain. The subscription stream stays open across those reconnects.
//! When the stream ends, the detector emits [`ChainEvent::FeedEnded`], logs
//! [`ReorgError::FeedEnded`], and stops. It does not call `watch_blocks`.
//! That client cannot serve another request.
//! A failed `subscribe_blocks` other than `PubsubUnavailable` is logged, and the
//! detector then polls. `PubsubUnavailable`, or a client with no pubsub frontend,
//! polls from the start.
//! [`ReorgProvider::shutdown`] and dropping the provider that spawned the detector
//! stop the task. That stop does not start polling.
//!
//! Request timeouts are configured on the Alloy provider. This layer has no timeout knob.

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
