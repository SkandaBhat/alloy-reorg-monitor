use alloy_primitives::B256;
use alloy_rpc_types::Block;
use hashbrown::HashMap;
use smallvec::SmallVec;
use crate::{ChainEvent, ReorgEvent, ForkEvent, NewBlockEvent, ReorgError, Result};

type Idx = usize;

/// Internal node in the block tree
#[derive(Debug, Clone)]
struct Node {
    hash: B256,
    parent: Option<Idx>,
    number: u64,
    children: SmallVec<[Idx; 2]>,
    canonical: bool,
}

/// Block tree for efficient reorg detection
pub struct BlockTree {
    /// Arena storage for nodes
    arena: Vec<Node>,
    /// Block storage (parallel to arena)
    blocks: Vec<Block>,
    /// Hash to index mapping
    index: HashMap<B256, Idx>,
    /// Current canonical tip index
    best: Idx,
    /// Configuration lookback depth
    lookback: u64,
}

impl BlockTree {
    /// Create a new block tree with genesis block
    pub fn new(genesis: Block, lookback: u64) -> Self {
        let genesis_hash = genesis.header.hash;
        let genesis_number = genesis.header.number;
        
        let node = Node {
            hash: genesis_hash,
            parent: None,
            number: genesis_number,
            children: SmallVec::new(),
            canonical: true,
        };
        
        let mut index = HashMap::new();
        index.insert(genesis_hash, 0);
        
        Self {
            arena: vec![node],
            blocks: vec![genesis],
            index,
            best: 0,
            lookback,
        }
    }
    
    /// Insert a block and return a chain event if something interesting happens
    pub fn insert(&mut self, block: Block) -> Result<Option<ChainEvent>> {
        let block_hash = block.header.hash;
        let block_number = block.header.number;
        let parent_hash = block.header.parent_hash;
        
        tracing::trace!(
            "Inserting block {} at height {} (parent: {})",
            block_hash,
            block_number,
            parent_hash
        );
        
        // Check if block already exists
        if self.index.contains_key(&block_hash) {
            tracing::trace!("Block {} already exists, skipping", block_hash);
            return Ok(None);
        }
        
        // Find parent
        let parent_idx = match self.index.get(&parent_hash) {
            Some(&idx) => idx,
            None => {
                // Parent not found - gap in our knowledge
                tracing::warn!(
                    "Parent {} not found for block {} at height {}. Current tip: {}",
                    parent_hash,
                    block_hash,
                    block_number,
                    self.arena[self.best].number
                );
                return Ok(None);
            }
        };
        
        // Create new node
        let idx = self.arena.len();
        let node = Node {
            hash: block_hash,
            parent: Some(parent_idx),
            number: block_number,
            children: SmallVec::new(),
            canonical: false,
        };
        
        // Add to storage
        self.arena.push(node);
        self.blocks.push(block.clone());
        self.index.insert(block_hash, idx);
        
        // Update parent's children
        self.arena[parent_idx].children.push(idx);
        
        tracing::trace!(
            "Added block {} as child of {} (parent has {} children now)",
            block_hash,
            parent_hash,
            self.arena[parent_idx].children.len()
        );
        
        // Check if we have a competing block at the same height (potential fork)
        if let Some(existing_idx) = self.find_block_at_height(block_number) {
            // Skip if it's the same block we just inserted
            if existing_idx != idx {
                let existing_block = &self.blocks[existing_idx];
                let existing_hash = existing_block.header.hash;
                
                // Check if they have different parents (actual fork)
                if existing_block.header.parent_hash != block.header.parent_hash {
                    tracing::info!(
                        "Fork detected at height {}! Block {} competes with existing {}",
                        block_number,
                        block_hash,
                        existing_hash
                    );
                    
                    // Find the fork point (common ancestor)
                    let (fork_point, fork_height) = self.find_common_ancestor(idx, existing_idx)?;
                    
                    // Create fork event
                    let fork_event = ForkEvent {
                        competing_block: self.blocks[idx].clone(),
                        canonical_block: existing_block.clone(),
                        fork_point,
                        fork_height,
                    };
                    
                    // Don't update best tip yet - wait for longer chain
                    return Ok(Some(ChainEvent::Fork(fork_event)));
                }
            }
        }
        
        // Check if this is a better tip
        let old_best_number = self.arena[self.best].number;
        if block_number > old_best_number {
            tracing::debug!(
                "New best tip: block {} at height {} (previous best: {} at height {})",
                block_hash,
                block_number,
                self.arena[self.best].hash,
                old_best_number
            );
            
            // Check if this is actually a reorg or just normal extension
            let is_reorg = !self.is_ancestor(self.best, idx);
            
            if is_reorg {
                let reorg_start = std::time::Instant::now();
                tracing::info!("REORG DETECTED! Creating reorg event...");
                // New best tip - potential reorg
                let event = self.create_reorg_event(self.best, idx)?;
                
                // Update canonical flags
                self.update_canonical_path(idx);
                self.best = idx;
                
                // Prune old blocks
                self.prune();
                
                tracing::debug!("Reorg event creation took {:?}", reorg_start.elapsed());
                
                Ok(Some(ChainEvent::Reorg(event)))
            } else {
                tracing::trace!("Normal chain extension, no reorg");
                // Just a normal extension
                let old_tip = self.best;
                
                // Check if this is a direct extension of the previous tip
                let is_tip_extension = self.arena[idx].parent == Some(old_tip);
                
                // Clone the block before pruning changes indices
                let block_clone = self.blocks[idx].clone();
                
                self.update_canonical_path(idx);
                self.best = idx;
                self.prune();
                
                // Emit NewBlock event
                let new_block_event = NewBlockEvent {
                    block: block_clone,
                    is_tip_extension,
                };
                
                Ok(Some(ChainEvent::NewBlock(new_block_event)))
            }
        } else if block_number == old_best_number {
            // Block at same height as tip but didn't trigger fork detection
            // This shouldn't happen with our fork detection above, but just in case
            tracing::trace!(
                "Block {} at same height {} as current tip",
                block_hash,
                block_number
            );
            Ok(None)
        } else {
            // Block is older than current tip - could be filling a gap
            tracing::trace!(
                "Block {} at height {} is older than current tip at height {}",
                block_hash,
                block_number,
                old_best_number
            );
            
            // Check if this block fills a gap in the canonical chain
            if self.is_ancestor(idx, self.best) {
                // This block is now part of the canonical chain (gap fill)
                self.arena[idx].canonical = true;
                
                // Clone the block before any potential modifications
                let block_clone = self.blocks[idx].clone();
                
                let new_block_event = NewBlockEvent {
                    block: block_clone,
                    is_tip_extension: false, // It's a gap fill
                };
                
                Ok(Some(ChainEvent::NewBlock(new_block_event)))
            } else {
                // Non-canonical old block
                Ok(None)
            }
        }
    }
    
    /// Check if `ancestor` is an ancestor of `descendant`
    fn is_ancestor(&self, ancestor: Idx, descendant: Idx) -> bool {
        let mut current = descendant;
        while let Some(parent) = self.arena[current].parent {
            if parent == ancestor {
                return true;
            }
            current = parent;
        }
        false
    }
    
    /// Check if a block hash exists in the tree
    pub fn contains(&self, hash: &B256) -> bool {
        self.index.contains_key(hash)
    }
    
    /// Get the current canonical tip height
    pub fn tip_number(&self) -> u64 {
        self.arena[self.best].number
    }
    
    /// Find a block at a specific height
    fn find_block_at_height(&self, height: u64) -> Option<Idx> {
        // For now, simple linear search - could optimize with height index
        self.arena.iter()
            .enumerate()
            .find(|(_, node)| node.number == height && node.canonical)
            .map(|(idx, _)| idx)
    }
    
    /// Find common ancestor of two blocks
    fn find_common_ancestor(&self, idx1: Idx, idx2: Idx) -> Result<(B256, u64)> {
        let mut current1 = idx1;
        let mut current2 = idx2;
        
        // Walk back until we find common ancestor
        while current1 != current2 {
            let height1 = self.arena[current1].number;
            let height2 = self.arena[current2].number;
            
            match height1.cmp(&height2) {
                std::cmp::Ordering::Greater => {
                    current1 = self.arena[current1]
                        .parent
                        .ok_or(ReorgError::Internal("orphaned chain"))?;
                }
                std::cmp::Ordering::Less => {
                    current2 = self.arena[current2]
                        .parent
                        .ok_or(ReorgError::Internal("orphaned chain"))?;
                }
                std::cmp::Ordering::Equal => {
                    current1 = self.arena[current1]
                        .parent
                        .ok_or(ReorgError::Internal("orphaned chain"))?;
                    current2 = self.arena[current2]
                        .parent
                        .ok_or(ReorgError::Internal("orphaned chain"))?;
                }
            }
        }
        
        Ok((self.arena[current1].hash, self.arena[current1].number))
    }
    
    /// Create a reorg event between two tips
    fn create_reorg_event(&self, old_tip: Idx, new_tip: Idx) -> Result<ReorgEvent> {
        tracing::debug!(
            "Creating reorg event: old_tip={} (block {} at height {}), new_tip={} (block {} at height {})",
            old_tip,
            self.arena[old_tip].hash,
            self.arena[old_tip].number,
            new_tip,
            self.arena[new_tip].hash,
            self.arena[new_tip].number
        );
        
        let mut old_chain = Vec::new();
        let mut new_chain = Vec::new();
        
        let mut old_idx = old_tip;
        let mut new_idx = new_tip;
        
        // Walk back until we find common ancestor
        while old_idx != new_idx {
            let old_height = self.arena[old_idx].number;
            let new_height = self.arena[new_idx].number;
            
            tracing::trace!(
                "Walking back: old={} (height {}), new={} (height {})",
                old_idx,
                old_height,
                new_idx,
                new_height
            );
            
            match old_height.cmp(&new_height) {
                std::cmp::Ordering::Greater => {
                    old_chain.push(self.blocks[old_idx].clone());
                    old_idx = self.arena[old_idx]
                        .parent
                        .ok_or(ReorgError::Internal("orphaned old chain"))?;
                }
                std::cmp::Ordering::Less => {
                    new_chain.push(self.blocks[new_idx].clone());
                    new_idx = self.arena[new_idx]
                        .parent
                        .ok_or(ReorgError::Internal("orphaned new chain"))?;
                }
                std::cmp::Ordering::Equal => {
                    old_chain.push(self.blocks[old_idx].clone());
                    new_chain.push(self.blocks[new_idx].clone());
                    old_idx = self.arena[old_idx]
                        .parent
                        .ok_or(ReorgError::Internal("orphaned old chain"))?;
                    new_idx = self.arena[new_idx]
                        .parent
                        .ok_or(ReorgError::Internal("orphaned new chain"))?;
                }
            }
        }
        
        // old_idx == new_idx now points to common ancestor
        let ancestor = self.arena[old_idx].hash;
        let ancestor_height = self.arena[old_idx].number;
        let depth = old_chain.len() as u64;
        
        tracing::info!(
            "Found common ancestor: {} at height {}, reorg depth: {}",
            ancestor,
            ancestor_height,
            depth
        );
        
        // Reverse to get tip → ancestor order
        old_chain.reverse();
        new_chain.reverse();
        
        Ok(ReorgEvent {
            old_chain,
            new_chain,
            ancestor,
            ancestor_height,
            depth,
        })
    }
    
    /// Update canonical flags along the path to a node
    fn update_canonical_path(&mut self, tip: Idx) {
        // First, mark all as non-canonical
        for node in &mut self.arena {
            node.canonical = false;
        }
        
        // Then mark path from tip to genesis as canonical
        let mut idx = Some(tip);
        while let Some(i) = idx {
            self.arena[i].canonical = true;
            idx = self.arena[i].parent;
        }
    }
    
    /// Prune blocks outside the lookback window
    fn prune(&mut self) {
        let horizon = self.arena[self.best]
            .number
            .saturating_sub(self.lookback);
        
        // Collect indices to keep
        let mut keep_indices = Vec::new();
        for (i, node) in self.arena.iter().enumerate() {
            let keep = node.canonical && node.number >= horizon || 
                      node.number >= horizon;
            if keep {
                keep_indices.push(i);
            } else {
                self.index.remove(&node.hash);
            }
        }
        
        // Early return if nothing to prune
        if keep_indices.len() == self.arena.len() {
            return;
        }
        
        // Create index remapping
        let mut remap = vec![None; self.arena.len()];
        for (new_idx, &old_idx) in keep_indices.iter().enumerate() {
            remap[old_idx] = Some(new_idx);
        }
        
        // Build new arena and blocks
        let mut new_arena = Vec::with_capacity(keep_indices.len());
        let mut new_blocks = Vec::with_capacity(keep_indices.len());
        
        for &old_idx in &keep_indices {
            let mut node = self.arena[old_idx].clone();
            
            // Remap parent
            if let Some(parent) = node.parent {
                node.parent = remap[parent];
            }
            
            // Remap children
            node.children = node.children
                .into_iter()
                .filter_map(|child| remap[child])
                .collect();
            
            new_arena.push(node);
            new_blocks.push(self.blocks[old_idx].clone());
        }
        
        // Update index with new positions
        self.index.clear();
        for (new_idx, node) in new_arena.iter().enumerate() {
            self.index.insert(node.hash, new_idx);
        }
        
        // Update best tip index
        self.best = remap[self.best].expect("best tip was pruned");
        
        // Replace storage
        self.arena = new_arena;
        self.blocks = new_blocks;
    }
}