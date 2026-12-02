#![cfg_attr(docsrs, feature(doc_cfg))]
#![doc = include_str!("../README.md")]
#![warn(missing_docs)]
#![forbid(unsafe_code)]

mod error;
mod events;
mod layer;
mod task;
mod tree;

pub use error::{DetectorStopped, ReorgError};
pub use events::{ChainEvent, EventReceiver, ReorgExt};
pub use layer::{ReorgLayer, ReorgProvider};
pub use tree::HeaderHash;
