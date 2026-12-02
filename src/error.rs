use alloy_transport::TransportError;
use thiserror::Error;

/// Failure from the reorg detector.
///
/// [`crate::ReorgProvider::spawn_reorg_monitor`] logs this with `tracing` and does not return it.
/// A new variant can be added without a breaking change.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum ReorgError {
    /// The provider failed while loading the genesis block.
    #[error("provider failed while loading the genesis block: {0}")]
    Provider(#[source] TransportError),

    /// The provider returned no block at height 0.
    #[error("genesis block not found")]
    NoGenesis,

    /// Subscribing to new block hashes failed.
    #[error("failed to subscribe to new blocks: {0}")]
    WatchBlocks(#[source] TransportError),
}

#[cfg(test)]
mod tests {
    use super::ReorgError;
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
}
