use crate::events::ChainEvent;
use alloy_consensus::BlockHeader;
use alloy_primitives::B256;
use std::collections::{HashMap, HashSet};

struct Node<H> {
    header: H,
    parent: Option<B256>,
    children: Vec<B256>,
}

pub(crate) struct ForkArena<H> {
    nodes: HashMap<B256, Node<H>>,
    root: B256,
    best_tip: B256,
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
        let root = genesis.hash();
        let mut nodes = HashMap::new();
        nodes.insert(
            root,
            Node {
                header: genesis,
                parent: None,
                children: Vec::new(),
            },
        );
        Self {
            nodes,
            root,
            best_tip: root,
            lookback,
        }
    }

    pub(crate) fn insert(&mut self, header: H) -> (Option<ChainEvent>, Option<B256>) {
        self.observe(header, false)
    }

    pub(crate) fn observe_head(&mut self, header: H) -> (Option<ChainEvent>, Option<B256>) {
        self.observe(header, true)
    }

    pub(crate) fn contains(&self, hash: B256) -> bool {
        self.nodes.contains_key(&hash)
    }

    pub(crate) fn canonical_tip(&self) -> B256 {
        self.best_tip
    }

    fn observe(&mut self, header: H, as_head: bool) -> (Option<ChainEvent>, Option<B256>) {
        let block_hash = header.hash();
        if self.nodes.contains_key(&block_hash) {
            return (self.adopt_existing(block_hash, as_head), None);
        }

        let parent_hash = header.parent_hash();
        if !self.nodes.contains_key(&parent_hash) {
            return (None, Some(parent_hash));
        }

        self.nodes.insert(
            block_hash,
            Node {
                header,
                parent: Some(parent_hash),
                children: Vec::new(),
            },
        );
        self.nodes
            .get_mut(&parent_hash)
            .expect("parent is stored")
            .children
            .push(block_hash);
        self.relink_orphans(block_hash);
        (self.classify(block_hash, as_head), None)
    }

    fn relink_orphans(&mut self, parent_hash: B256) {
        let orphans: Vec<B256> = self
            .nodes
            .iter()
            .filter_map(|(&hash, node)| {
                (hash != parent_hash
                    && node.parent.is_none()
                    && node.header.parent_hash() == parent_hash)
                    .then_some(hash)
            })
            .collect();
        let mut orphans = orphans;
        orphans.sort();
        for child in orphans {
            self.nodes.get_mut(&child).expect("orphan").parent = Some(parent_hash);
            self.nodes
                .get_mut(&parent_hash)
                .expect("parent")
                .children
                .push(child);
        }
    }

    fn adopt_existing(&mut self, hash: B256, as_head: bool) -> Option<ChainEvent> {
        if !as_head || hash == self.best_tip {
            return None;
        }
        Some(self.move_tip(hash))
    }

    fn classify(&mut self, hash: B256, as_head: bool) -> Option<ChainEvent> {
        let old_tip = self.best_tip;
        let new_number = self.nodes[&hash].header.number();
        let old_number = self.nodes[&old_tip].header.number();
        let adopt = self.has_ancestor(hash, old_tip) || as_head || new_number > old_number;
        if adopt {
            return Some(self.move_tip(hash));
        }
        self.fork_or_quiet(hash)
    }

    fn move_tip(&mut self, new_tip: B256) -> ChainEvent {
        let old_tip = self.best_tip;
        self.best_tip = new_tip;
        if self.has_ancestor(new_tip, old_tip) {
            let header = &self.nodes[&new_tip].header;
            return ChainEvent::NewBlock {
                hash: header.hash(),
                number: header.number(),
            };
        }
        self.reorg_between(old_tip, new_tip)
    }

    fn fork_or_quiet(&self, hash: B256) -> Option<ChainEvent> {
        let parent = self.nodes[&hash].parent?;
        let competing = self.nodes[&parent]
            .children
            .iter()
            .copied()
            .find(|&child| child != hash && self.has_ancestor(self.best_tip, child))?;
        let new_header = &self.nodes[&hash].header;
        let competing_header = &self.nodes[&competing].header;
        Some(ChainEvent::Fork {
            new: new_header.hash(),
            competing: competing_header.hash(),
            number: new_header.number(),
        })
    }

    fn has_ancestor(&self, mut node: B256, ancestor: B256) -> bool {
        loop {
            if node == ancestor {
                return true;
            }
            match self.nodes[&node].parent {
                Some(parent) => node = parent,
                None => return false,
            }
        }
    }

    fn reorg_between(&self, old_tip: B256, new_tip: B256) -> ChainEvent {
        let diverged = self.divergent(old_tip, new_tip);
        ChainEvent::Reorg {
            depth: diverged.old_chain.len(),
            old_tip,
            new_tip,
            ancestor: diverged.ancestor,
            old_chain: diverged.old_chain,
            new_chain: diverged.new_chain,
        }
    }

    fn divergent(&self, old_tip: B256, new_tip: B256) -> Diverged {
        let old_path = self.path_from_tip(old_tip);
        let new_path = self.path_from_tip(new_tip);

        if let Some(&ancestor) = old_path.iter().find(|hash| new_path.contains(hash)) {
            return Diverged {
                ancestor,
                old_chain: above(&old_path, ancestor),
                new_chain: above(&new_path, ancestor),
            };
        }

        let old_root = *old_path.last().expect("path includes the tip");
        let new_root = *new_path.last().expect("path includes the tip");
        let old_parent = self.nodes[&old_root].header.parent_hash();
        let new_parent = self.nodes[&new_root].header.parent_hash();

        if new_path.contains(&old_parent) {
            return Diverged {
                ancestor: old_parent,
                old_chain: chronological(&old_path),
                new_chain: above(&new_path, old_parent),
            };
        }
        if old_path.contains(&new_parent) {
            return Diverged {
                ancestor: new_parent,
                old_chain: above(&old_path, new_parent),
                new_chain: chronological(&new_path),
            };
        }
        if old_parent == new_parent {
            return Diverged {
                ancestor: old_parent,
                old_chain: chronological(&old_path),
                new_chain: chronological(&new_path),
            };
        }
        if new_root == self.root {
            return Diverged {
                ancestor: new_root,
                old_chain: chronological(&old_path),
                new_chain: above(&new_path, new_root),
            };
        }
        if old_root == self.root {
            return Diverged {
                ancestor: old_root,
                old_chain: above(&old_path, old_root),
                new_chain: chronological(&new_path),
            };
        }

        Diverged {
            ancestor: old_parent,
            old_chain: chronological(&old_path),
            new_chain: chronological(&new_path),
        }
    }

    fn path_from_tip(&self, tip: B256) -> Vec<B256> {
        let mut path = Vec::new();
        let mut current = tip;
        loop {
            path.push(current);
            match self.nodes[&current].parent {
                Some(parent) => current = parent,
                None => return path,
            }
        }
    }

    pub(crate) fn prune(&mut self) {
        let best_height = self.nodes[&self.best_tip].header.number();
        if best_height <= self.lookback as u64 {
            return;
        }
        let prune_height = best_height - self.lookback as u64;

        let mut keep = HashSet::new();
        let mut sibling_parents = Vec::new();
        let mut current = self.best_tip;
        loop {
            let node = &self.nodes[&current];
            if node.header.number() >= prune_height {
                keep.insert(current);
                // The parent may already be gone, which clears `parent`.
                // Same-height forks still share that parent hash.
                sibling_parents.push(node.header.parent_hash());
            }
            match node.parent {
                Some(parent) => current = parent,
                None => break,
            }
        }

        for (&hash, node) in &self.nodes {
            if node.header.number() >= prune_height
                && sibling_parents.contains(&node.header.parent_hash())
            {
                keep.insert(hash);
            }
        }
        keep.insert(self.root);

        self.nodes.retain(|hash, _| keep.contains(hash));
        for node in self.nodes.values_mut() {
            if node.parent.is_some_and(|parent| !keep.contains(&parent)) {
                node.parent = None;
            }
            node.children.retain(|child| keep.contains(child));
        }
    }
}

fn above(path: &[B256], ancestor: B256) -> Vec<B256> {
    let mut chain: Vec<B256> = path
        .iter()
        .copied()
        .take_while(|hash| *hash != ancestor)
        .collect();
    chain.reverse();
    chain
}

fn chronological(path: &[B256]) -> Vec<B256> {
    path.iter().rev().copied().collect()
}
