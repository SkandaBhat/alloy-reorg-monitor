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

struct Diverged {
    ancestor: B256,
    old_chain: Vec<B256>,
    new_chain: Vec<B256>,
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

    pub(crate) fn insert(&mut self, header: H) -> (Option<ChainEvent>, SmallVec<[B256; 8]>) {
        self.observe(header, false)
    }

    pub(crate) fn observe_head(&mut self, header: H) -> (Option<ChainEvent>, SmallVec<[B256; 8]>) {
        self.observe(header, true)
    }

    pub(crate) fn contains(&self, hash: B256) -> bool {
        self.index.contains_key(&hash)
    }

    pub(crate) fn canonical_tip(&self) -> B256 {
        self.nodes[self.best_tip as usize].header.hash()
    }

    fn observe(&mut self, header: H, as_head: bool) -> (Option<ChainEvent>, SmallVec<[B256; 8]>) {
        let block_hash = header.hash();

        if let Some(&existing) = self.index.get(&block_hash) {
            return (self.adopt_existing(existing, as_head), SmallVec::new());
        }

        let parent_hash = header.parent_hash();
        let Some(parent_id) = self.index.get(&parent_hash).copied() else {
            let mut missing = SmallVec::new();
            missing.push(parent_hash);
            return (None, missing);
        };

        let node_id = self.nodes.len() as NodeId;
        self.nodes.push(Node {
            header,
            parent: Some(parent_id),
            children: SmallVec::new(),
        });
        self.index.insert(block_hash, node_id);
        self.nodes[parent_id as usize].children.push(node_id);
        self.relink_orphans(node_id);

        (self.classify(node_id, as_head), SmallVec::new())
    }

    fn relink_orphans(&mut self, parent_id: NodeId) {
        let parent_hash = self.hash_of(parent_id);
        let mut orphans = Vec::new();
        for (index, node) in self.nodes.iter().enumerate().skip(1) {
            let id = index as NodeId;
            if id != parent_id && node.parent.is_none() && node.header.parent_hash() == parent_hash
            {
                orphans.push(id);
            }
        }
        for child_id in orphans {
            self.nodes[child_id as usize].parent = Some(parent_id);
            self.nodes[parent_id as usize].children.push(child_id);
        }
    }

    fn adopt_existing(&mut self, node_id: NodeId, as_head: bool) -> Option<ChainEvent> {
        if !as_head || node_id == self.best_tip {
            return None;
        }
        Some(self.move_tip(node_id))
    }

    fn classify(&mut self, node_id: NodeId, as_head: bool) -> Option<ChainEvent> {
        let old_tip = self.best_tip;
        let new_number = self.nodes[node_id as usize].header.number();
        let old_number = self.nodes[old_tip as usize].header.number();
        let adopt = self.has_ancestor(node_id, old_tip) || as_head || new_number > old_number;
        if adopt {
            return Some(self.move_tip(node_id));
        }
        self.fork_or_quiet(node_id)
    }

    fn move_tip(&mut self, new_tip: NodeId) -> ChainEvent {
        let old_tip = self.best_tip;
        self.best_tip = new_tip;
        if self.has_ancestor(new_tip, old_tip) {
            let header = &self.nodes[new_tip as usize].header;
            return ChainEvent::NewBlock {
                hash: header.hash(),
                number: header.number(),
            };
        }
        self.reorg_between(old_tip, new_tip)
    }

    fn fork_or_quiet(&self, node_id: NodeId) -> Option<ChainEvent> {
        let parent_id = self.nodes[node_id as usize].parent?;
        let competing = self.nodes[parent_id as usize]
            .children
            .iter()
            .copied()
            .find(|&child| child != node_id && self.has_ancestor(self.best_tip, child))?;
        let new_header = &self.nodes[node_id as usize].header;
        let competing_header = &self.nodes[competing as usize].header;
        Some(ChainEvent::Fork {
            new: new_header.hash(),
            competing: competing_header.hash(),
            number: new_header.number(),
        })
    }

    fn has_ancestor(&self, node: NodeId, ancestor: NodeId) -> bool {
        let mut current = node;
        loop {
            if current == ancestor {
                return true;
            }
            match self.nodes[current as usize].parent {
                Some(parent) => current = parent,
                None => return false,
            }
        }
    }

    fn reorg_between(&self, old_tip: NodeId, new_tip: NodeId) -> ChainEvent {
        let diverged = self.divergent(old_tip, new_tip);
        ChainEvent::Reorg {
            depth: diverged.old_chain.len(),
            old_tip: self.nodes[old_tip as usize].header.hash(),
            new_tip: self.nodes[new_tip as usize].header.hash(),
            ancestor: diverged.ancestor,
            old_chain: diverged.old_chain,
            new_chain: diverged.new_chain,
        }
    }

    fn divergent(&self, old_tip: NodeId, new_tip: NodeId) -> Diverged {
        let old_path = self.path_from_tip(old_tip);
        let new_path = self.path_from_tip(new_tip);

        if let Some(ancestor) = old_path.iter().copied().find(|id| new_path.contains(id)) {
            return Diverged {
                ancestor: self.hash_of(ancestor),
                old_chain: self.above(&old_path, ancestor),
                new_chain: self.above(&new_path, ancestor),
            };
        }

        let old_root = old_path[old_path.len() - 1];
        let new_root = new_path[new_path.len() - 1];
        let old_parent = self.nodes[old_root as usize].header.parent_hash();
        let new_parent = self.nodes[new_root as usize].header.parent_hash();

        if let Some(ancestor) = self.find_hash(&new_path, old_parent) {
            return Diverged {
                ancestor: old_parent,
                old_chain: self.chronological(&old_path),
                new_chain: self.above(&new_path, ancestor),
            };
        }

        if let Some(ancestor) = self.find_hash(&old_path, new_parent) {
            return Diverged {
                ancestor: new_parent,
                old_chain: self.above(&old_path, ancestor),
                new_chain: self.chronological(&new_path),
            };
        }

        if old_parent == new_parent {
            return Diverged {
                ancestor: old_parent,
                old_chain: self.chronological(&old_path),
                new_chain: self.chronological(&new_path),
            };
        }

        if self.genesis(new_root) {
            return Diverged {
                ancestor: self.hash_of(new_root),
                old_chain: self.chronological(&old_path),
                new_chain: self.above(&new_path, new_root),
            };
        }

        if self.genesis(old_root) {
            return Diverged {
                ancestor: self.hash_of(old_root),
                old_chain: self.above(&old_path, old_root),
                new_chain: self.chronological(&new_path),
            };
        }

        Diverged {
            ancestor: old_parent,
            old_chain: self.chronological(&old_path),
            new_chain: self.chronological(&new_path),
        }
    }

    fn path_from_tip(&self, tip: NodeId) -> Vec<NodeId> {
        let mut path = Vec::new();
        let mut current = tip;
        loop {
            path.push(current);
            match self.nodes[current as usize].parent {
                Some(parent) => current = parent,
                None => return path,
            }
        }
    }

    fn above(&self, path: &[NodeId], ancestor: NodeId) -> Vec<B256> {
        let mut chain: Vec<B256> = path
            .iter()
            .copied()
            .take_while(|id| *id != ancestor)
            .map(|id| self.hash_of(id))
            .collect();
        chain.reverse();
        chain
    }

    fn chronological(&self, path: &[NodeId]) -> Vec<B256> {
        path.iter()
            .rev()
            .copied()
            .map(|id| self.hash_of(id))
            .collect()
    }

    fn hash_of(&self, node_id: NodeId) -> B256 {
        self.nodes[node_id as usize].header.hash()
    }

    fn find_hash(&self, path: &[NodeId], hash: B256) -> Option<NodeId> {
        path.iter().copied().find(|&id| self.hash_of(id) == hash)
    }

    fn genesis(&self, node_id: NodeId) -> bool {
        node_id == 0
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
