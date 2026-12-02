use crate::events::ChainEvent;
use alloy_consensus::BlockHeader;
use alloy_primitives::B256;
use hashbrown::HashMap;
use smallvec::SmallVec;

pub(crate) type NodeId = u32;

#[derive(Clone)]
pub(crate) struct Node<H> {
    pub(crate) header: H,
    pub(crate) parent: Option<NodeId>,
    pub(crate) children: SmallVec<[NodeId; 4]>,
}

pub(crate) struct ForkArena<H> {
    nodes: Vec<Node<H>>,
    index: HashMap<B256, NodeId>,
    best_tip: NodeId,
    lookback: usize,
}

/// Block hash for a header.
pub trait HeaderHash {
    /// Returns this header's block hash.
    fn hash(&self) -> B256;
}

impl HeaderHash for alloy_consensus::Header {
    fn hash(&self) -> B256 {
        self.hash_slow()
    }
}

// Implementation for RPC types Header which wraps alloy_consensus::Header
impl HeaderHash for alloy_rpc_types::Header {
    fn hash(&self) -> B256 {
        self.inner.hash_slow()
    }
}

impl<H> ForkArena<H>
where
    H: Clone + BlockHeader + HeaderHash,
{
    pub(crate) fn new(genesis: H, lookback: usize) -> Self {
        let genesis_hash = genesis.hash();
        let genesis_node = Node {
            header: genesis,
            parent: None,
            children: SmallVec::new(),
        };

        let mut nodes = Vec::with_capacity(lookback * 2);
        nodes.push(genesis_node);

        let mut index = HashMap::with_capacity(lookback * 2);
        index.insert(genesis_hash, 0);

        Self {
            nodes,
            index,
            best_tip: 0,
            lookback,
        }
    }

    /// Insert header; returns (event_if_any, list_of_missing_parents)
    pub(crate) fn insert(&mut self, header: H) -> (Option<ChainEvent>, SmallVec<[B256; 8]>) {
        let block_hash = header.hash();
        let block_number = header.number();
        let parent_hash = header.parent_hash();

        if self.index.contains_key(&block_hash) {
            return (None, SmallVec::new());
        }

        let parent_id = match self.index.get(&parent_hash) {
            Some(&id) => id,
            None => {
                let mut missing = SmallVec::new();
                missing.push(parent_hash);
                return (None, missing);
            }
        };

        let node_id = self.nodes.len() as NodeId;
        let node = Node {
            header: header.clone(),
            parent: Some(parent_id),
            children: SmallVec::new(),
        };

        self.nodes.push(node);
        self.index.insert(block_hash, node_id);

        self.nodes[parent_id as usize].children.push(node_id);

        let event = self.determine_event(node_id, parent_id);

        let current_best_height = self.nodes[self.best_tip as usize].header.number();
        if block_number > current_best_height
            || (block_number == current_best_height
                && block_hash < self.nodes[self.best_tip as usize].header.hash())
        {
            self.best_tip = node_id;
        }

        (event, SmallVec::new())
    }

    pub(crate) fn observe_head(&mut self, header: H) -> (Option<ChainEvent>, SmallVec<[B256; 8]>) {
        self.insert(header)
    }

    fn determine_event(&self, new_node_id: NodeId, parent_id: NodeId) -> Option<ChainEvent> {
        let new_node = &self.nodes[new_node_id as usize];
        let parent_node = &self.nodes[parent_id as usize];

        if parent_node.children.len() > 1 {
            let competing_id = parent_node
                .children
                .iter()
                .find(|&&id| id != new_node_id)
                .copied()
                .unwrap();
            let competing_node = &self.nodes[competing_id as usize];

            if self.is_canonical(competing_id) && !self.is_canonical(new_node_id) {
                return Some(ChainEvent::Fork {
                    new: new_node.header.hash(),
                    competing: competing_node.header.hash(),
                    number: new_node.header.number(),
                });
            } else if !self.is_canonical(competing_id) && self.is_canonical(new_node_id) {
                let (old_chain, new_chain) = self.get_reorg_chains(competing_id, new_node_id);
                let depth = old_chain.len().max(new_chain.len());

                return Some(ChainEvent::Reorg {
                    depth,
                    old_tip: competing_node.header.hash(),
                    new_tip: new_node.header.hash(),
                });
            }
        }

        Some(ChainEvent::NewBlock {
            hash: new_node.header.hash(),
            number: new_node.header.number(),
        })
    }

    fn is_canonical(&self, node_id: NodeId) -> bool {
        // A node is canonical if it's an ancestor of the best tip
        let mut current = self.best_tip;
        while let Some(parent_id) = self.nodes[current as usize].parent {
            if current == node_id {
                return true;
            }
            current = parent_id;
        }
        current == node_id // Check if it's the genesis
    }

    fn get_reorg_chains(&self, old_tip: NodeId, new_tip: NodeId) -> (Vec<NodeId>, Vec<NodeId>) {
        // Find common ancestor
        let mut old_chain = vec![];
        let mut new_chain = vec![];

        let mut old_current = old_tip;
        let mut new_current = new_tip;

        loop {
            let old_height = self.nodes[old_current as usize].header.number();
            let new_height = self.nodes[new_current as usize].header.number();

            if old_height > new_height {
                old_chain.push(old_current);
                if let Some(parent) = self.nodes[old_current as usize].parent {
                    old_current = parent;
                } else {
                    break;
                }
            } else if new_height > old_height {
                new_chain.push(new_current);
                if let Some(parent) = self.nodes[new_current as usize].parent {
                    new_current = parent;
                } else {
                    break;
                }
            } else {
                if old_current == new_current {
                    break;
                }
                old_chain.push(old_current);
                new_chain.push(new_current);

                if let (Some(old_parent), Some(new_parent)) = (
                    self.nodes[old_current as usize].parent,
                    self.nodes[new_current as usize].parent,
                ) {
                    old_current = old_parent;
                    new_current = new_parent;
                } else {
                    break;
                }
            }
        }

        (old_chain, new_chain)
    }

    /// Remove branches deeper than `best_tip.number - lookback`.
    pub(crate) fn prune(&mut self) {
        if self.nodes.is_empty() {
            return;
        }

        let best_height = self.nodes[self.best_tip as usize].header.number();
        if best_height <= self.lookback as u64 {
            return;
        }

        let prune_height = best_height - self.lookback as u64;

        let mut keep_nodes = HashMap::new();
        let mut current = self.best_tip;

        loop {
            let node = &self.nodes[current as usize];
            if node.header.number() >= prune_height {
                keep_nodes.insert(current, true);

                // Also keep siblings (forks at this height)
                if let Some(parent_id) = node.parent {
                    let parent = &self.nodes[parent_id as usize];
                    for &child_id in &parent.children {
                        if self.nodes[child_id as usize].header.number() >= prune_height {
                            keep_nodes.insert(child_id, true);
                        }
                    }
                }
            }

            if let Some(parent_id) = node.parent {
                current = parent_id;
            } else {
                break;
            }
        }

        // Always keep genesis
        keep_nodes.insert(0, true);

        let mut new_nodes = Vec::with_capacity(keep_nodes.len());
        let mut old_to_new = HashMap::new();
        let mut new_index = HashMap::new();

        for (old_id, node) in self.nodes.iter().enumerate() {
            if keep_nodes.contains_key(&(old_id as NodeId)) {
                let new_id = new_nodes.len() as NodeId;
                old_to_new.insert(old_id as NodeId, new_id);
                new_index.insert(node.header.hash(), new_id);
                new_nodes.push(node.clone());
            }
        }

        for node in &mut new_nodes {
            if let Some(parent_id) = node.parent {
                node.parent = old_to_new.get(&parent_id).copied();
            }

            node.children = node
                .children
                .iter()
                .filter_map(|&child_id| old_to_new.get(&child_id).copied())
                .collect();
        }

        self.best_tip = old_to_new[&self.best_tip];

        self.nodes = new_nodes;
        self.index = new_index;
    }
}
