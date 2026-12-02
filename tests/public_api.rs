//! Snapshot of the public API.
//!
//! `cargo test` checks that the snapshot names the root items. It does not
//! rebuild the listing. CI diffs the full listing with cargo-public-api 0.53.0
//! on nightly-2026-12-02.
//!
//! ```text
//! cargo +nightly-2026-12-02 public-api -ss --all-features --color never | diff -u tests/public-api.txt -
//! ```
//!
//! `-ss` omits blanket impls and auto traits.

const PUBLIC_API: &str = include_str!("public-api.txt");

#[test]
fn listing_names_the_root_items() {
    for item in [
        "#[non_exhaustive] pub enum alloy_reorg_monitor::ChainEvent",
        "#[non_exhaustive] pub enum alloy_reorg_monitor::ReorgError",
        "#[non_exhaustive] pub struct alloy_reorg_monitor::ReorgLayer",
        "pub fn alloy_reorg_monitor::ReorgLayer::poll_interval(self, core::time::Duration) -> Self",
        "pub struct alloy_reorg_monitor::DetectorStopped",
        "pub fn alloy_reorg_monitor::ReorgProvider<P, N>::shutdown(&self)",
        "pub fn alloy_reorg_monitor::ReorgProvider<P, N>::spawn_reorg_monitor(&self) -> core::result::Result<alloy_reorg_monitor::EventReceiver, alloy_reorg_monitor::DetectorStopped>",
        "pub type alloy_reorg_monitor::EventReceiver",
        "pub trait alloy_reorg_monitor::HeaderHash",
        "pub trait alloy_reorg_monitor::ReorgExt",
        "pub alloy_reorg_monitor::ChainEvent::DeepReorg",
        "pub alloy_reorg_monitor::ChainEvent::DeepReorg::old_tip: alloy_primitives::aliases::B256",
        "pub alloy_reorg_monitor::ChainEvent::DeepReorg::new_tip: alloy_primitives::aliases::B256",
        "pub alloy_reorg_monitor::ChainEvent::DeepReorg::number: u64",
        "pub alloy_reorg_monitor::ChainEvent::DeepReorg::lookback: usize",
        "pub alloy_reorg_monitor::ChainEvent::FeedEnded",
        "pub alloy_reorg_monitor::ReorgError::DeepReorg",
        "pub alloy_reorg_monitor::ReorgError::DeepReorg::head: alloy_primitives::aliases::B256",
        "pub alloy_reorg_monitor::ReorgError::DeepReorg::lookback: usize",
        "pub alloy_reorg_monitor::ReorgError::DeepReorg::number: u64",
        "pub alloy_reorg_monitor::ReorgError::Provider(alloy_transport::error::TransportError)",
        "pub alloy_reorg_monitor::ReorgError::NoGenesis",
        "pub alloy_reorg_monitor::ReorgError::WatchBlocks(alloy_transport::error::TransportError)",
        "pub alloy_reorg_monitor::ReorgError::FeedEnded",
    ] {
        assert!(
            PUBLIC_API.contains(item),
            "public API listing does not contain {item}"
        );
    }
}
