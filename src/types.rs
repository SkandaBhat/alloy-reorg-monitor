use alloy_primitives::B256;

/// Runtime configuration for the reorg monitor
#[derive(Debug, Clone)]
pub struct Config {
    /// Number of blocks to keep in canonical chain history
    pub lookback: u64,
    /// Size of the async channel for events
    pub channel_size: usize,
    /// Polling interval in milliseconds for HTTP providers
    pub poll_interval_ms: u64,
    /// RPC request timeout in milliseconds
    pub request_timeout_ms: u64,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            lookback: 128,
            channel_size: 64,
            poll_interval_ms: 1000,
            request_timeout_ms: 30_000,
        }
    }
}

/// Event emitted when a reorganization is detected
#[derive(Debug, Clone)]
pub struct ReorgEvent {
    /// Blocks from the old chain (tip → ancestor, inclusive)
    pub old_chain: Vec<alloy_rpc_types::Block>,
    /// Blocks from the new chain (tip → ancestor, inclusive)
    pub new_chain: Vec<alloy_rpc_types::Block>,
    /// Common ancestor block hash
    pub ancestor: B256,
    /// Height of the common ancestor
    pub ancestor_height: u64,
    /// Number of blocks reorganized
    pub depth: u64,
}

/// Event emitted when competing chains are detected (potential reorg)
#[derive(Debug, Clone)]
pub struct ForkEvent {
    /// The new competing block
    pub competing_block: alloy_rpc_types::Block,
    /// The current canonical block at the same height
    pub canonical_block: alloy_rpc_types::Block,
    /// Common ancestor of the fork
    pub fork_point: B256,
    /// Height where the chains diverged
    pub fork_height: u64,
}

/// Event emitted when a new block is added to the canonical chain
#[derive(Debug, Clone)]
pub struct NewBlockEvent {
    /// The new block
    pub block: alloy_rpc_types::Block,
    /// Whether this extends the previous tip (true) or fills a gap (false)
    pub is_tip_extension: bool,
}

/// Combined event type for monitor
#[derive(Debug, Clone)]
pub enum ChainEvent {
    /// A confirmed reorganization (new chain is longer)
    Reorg(ReorgEvent),
    /// A potential reorg (competing chains detected)
    Fork(ForkEvent),
    /// A new block added to the canonical chain
    NewBlock(NewBlockEvent),
}

/// Handle for controlling the monitor and receiving events
pub struct ReorgMonitorHandle {
    /// Channel for receiving chain events (reorgs and forks)
    pub event_rx: async_channel::Receiver<ChainEvent>,
    /// Internal control channel (for shutdown)
    pub(crate) control_tx: async_channel::Sender<ControlMsg>,
}

/// Internal control messages
#[derive(Debug)]
pub(crate) enum ControlMsg {
    Shutdown,
}

impl ReorgMonitorHandle {
    /// Gracefully shutdown the monitor
    pub async fn shutdown(self) -> crate::Result<()> {
        self.control_tx
            .send(ControlMsg::Shutdown)
            .await
            .map_err(|_| crate::error::ReorgError::Channel)?;
        // Drop the receiver to close the channel
        drop(self.event_rx);
        Ok(())
    }
}