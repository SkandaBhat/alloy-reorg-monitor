use alloy_primitives::B256;
use alloy_transport::TransportError;
use thiserror::Error;

/// Failure from the reorg detector.
///
/// [`crate::ReorgProvider::spawn_reorg_monitor`] logs this and does not return it.
/// [`Self::Provider`] while loading genesis, [`Self::NoGenesis`], [`Self::WatchBlocks`], and [`Self::FeedEnded`] stop the detector.
/// [`Self::DeepReorg`] reseeds the tree, emits [`crate::ChainEvent::DeepReorg`], and the detector keeps running.
/// A variant can be added without a breaking change.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum ReorgError {
    /// The provider failed while loading a block.
    ///
    /// Failure while loading genesis stops the detector. Failure while filling a gap leaves the tree unchanged.
    #[error("provider request failed: {0}")]
    Provider(#[source] TransportError),

    /// The provider returned no block at height 0.
    #[error("genesis block not found")]
    NoGenesis,

    /// `watch_blocks` failed before polling could start.
    #[error("failed to watch new blocks: {0}")]
    WatchBlocks(#[source] TransportError),

    /// The block subscription ended.
    ///
    /// The detector emits [`crate::ChainEvent::FeedEnded`] and stops. It does not call `watch_blocks`.
    #[error("block subscription ended")]
    FeedEnded,

    /// The parent walk reached the lookback bound with no stored ancestor.
    ///
    /// The detector reseeds from `head`, emits [`crate::ChainEvent::DeepReorg`], and keeps running.
    /// The walk rules live on that event.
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
/// A task that has already finished is stopped too. A later spawn returns this error.
/// Apply `ReorgLayer::layer` again for a new detector.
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
