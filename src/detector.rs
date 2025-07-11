use alloy_primitives::B256;
use alloy_rpc_types::Block;
use crate::{BlockTree, ChainEvent, Result};

/// Simple wrapper around BlockTree for cleaner API
pub struct Detector {
    tree: BlockTree,
}

impl Detector {
    /// Create a new detector with genesis block
    pub fn new(genesis: Block, lookback: u64) -> Self {
        Self {
            tree: BlockTree::new(genesis, lookback),
        }
    }
    
    /// Process a new block observation
    pub fn observe(&mut self, block: Block) -> Result<Option<ChainEvent>> {
        self.tree.insert(block)
    }
    
    /// Get the current canonical tip height
    pub fn tip_height(&self) -> u64 {
        self.tree.tip_number()
    }
    
    /// Check if a block hash exists in the tree
    pub fn has_block(&self, hash: &B256) -> bool {
        self.tree.contains(hash)
    }
}