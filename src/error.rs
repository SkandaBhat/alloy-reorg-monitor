use alloy_primitives::B256;
use alloy_transport::TransportError;
use thiserror::Error;

/// Failure from the reorg detector.
///
/// [`crate::ReorgProvider::spawn_reorg_monitor`] logs this with `tracing` and does not return it.
/// [`Self::Provider`] while loading genesis, [`Self::NoGenesis`], [`Self::WatchBlocks`], and [`Self::FeedEnded`] stop the detector.
/// For [`Self::DeepReorg`], the tree is reseeded from that head, [`crate::ChainEvent::DeepReorg`] is emitted, the error is logged, and the detector keeps running.
/// A new variant can be added without a breaking change.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum ReorgError {
    /// The provider failed while loading a block, including a parent walk.
    ///
    /// A failure while loading genesis stops the detector.
    /// A failure while filling a gap does not. The tree is left as it was.
    #[error("provider request failed: {0}")]
    Provider(#[source] TransportError),

    /// The provider returned no block at height 0.
    #[error("genesis block not found")]
    NoGenesis,

    /// `watch_blocks` failed before polling could start.
    #[error("failed to watch new blocks: {0}")]
    WatchBlocks(#[source] TransportError),

    /// The block subscription ended after the transport stopped reconnecting.
    ///
    /// The detector emits [`crate::ChainEvent::FeedEnded`] and stops.
    /// It does not call `watch_blocks`. Requests on that client fail after the pubsub service stops.
    #[error("block subscription ended")]
    FeedEnded,

    /// The parent walk reached the lookback window without a stored ancestor.
    ///
    /// The window floor is `number.saturating_sub(lookback as u64)`.
    /// The walk fetches a header at that height, including when the floor is zero.
    /// It connects when that header's parent is stored.
    /// It reseeds when that parent is missing, when a fetched header is below the floor, or after `lookback` fetches with no stored parent.
    ///
    /// The detector reseeds the tree from `head`, emits [`crate::ChainEvent::DeepReorg`], and logs this error.
    /// Monitoring continues. `ancestor` and the two chains are not known, so this is not [`crate::ChainEvent::Reorg`].
    #[error("reorg of block {number} ({head}) is deeper than the lookback window of {lookback}")]
    DeepReorg {
        /// Provider head that could not be connected to a stored ancestor.
        head: B256,
        /// Height of the provider head.
        number: u64,
        /// Missing parents the walk may fetch, and the number of headers kept behind a tip.
        lookback: usize,
    },
}

/// [`crate::ReorgProvider::spawn_reorg_monitor`] refused to start or attach a detector.
///
/// [`crate::ReorgProvider::shutdown`] stops the detector for the rest of this provider's life.
/// A task that has already finished is stopped too.
/// A later spawn returns this error and does not start another detector.
/// Apply `ReorgLayer::layer` again when you want a new detector.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DetectorStopped;

impl std::fmt::Display for DetectorStopped {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("reorg detector is stopped")
    }
}

impl std::error::Error for DetectorStopped {}

#[cfg(test)]
mod tests {
    use super::ReorgError;
    use alloy_primitives::B256;
    use alloy_transport::TransportErrorKind;
    use std::error::Error;

    #[test]
    fn no_genesis_displays() {
        assert_eq!(ReorgError::NoGenesis.to_string(), "genesis block not found");
    }

    #[test]
    fn provider_error_keeps_the_transport_source() {
        let err = ReorgError::Provider(TransportErrorKind::custom_str("connection refused"));
        assert!(err.to_string().contains("connection refused"));
        assert!(err.source().is_some());
    }

    #[test]
    fn watch_blocks_error_keeps_the_transport_source() {
        let err = ReorgError::WatchBlocks(TransportErrorKind::custom_str("filter dropped"));
        assert!(err.to_string().contains("filter dropped"));
        assert!(err.source().is_some());
    }

    #[test]
    fn feed_ended_stops_without_a_source() {
        let err = ReorgError::FeedEnded;
        assert_eq!(err.to_string(), "block subscription ended");
        assert!(err.source().is_none());
    }

    #[test]
    fn deep_reorg_names_the_head_and_the_window() {
        let err = ReorgError::DeepReorg {
            head: B256::ZERO,
            number: 9,
            lookback: 4,
        };
        match err {
            ReorgError::DeepReorg {
                head,
                number,
                lookback,
            } => {
                assert_eq!(head, B256::ZERO);
                assert_eq!(number, 9);
                assert_eq!(lookback, 4);
            }
            other => panic!("expected DeepReorg, got {other:?}"),
        }
        let text = err.to_string();
        assert!(text.contains("9"), "{text}");
        assert!(text.contains("4"), "{text}");
        assert!(text.contains("deeper than the lookback window"), "{text}");
        assert!(err.source().is_none());
    }

    #[test]
    fn detector_stopped_is_an_error() {
        let err = super::DetectorStopped;
        assert_eq!(err.to_string(), "reorg detector is stopped");
        assert!(std::error::Error::source(&err).is_none());
    }
}
