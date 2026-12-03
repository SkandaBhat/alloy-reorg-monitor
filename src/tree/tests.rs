use super::arena::*;
use super::harness::{
    assert_fork, assert_new, assert_quiet, assert_reorg, header, inserted, reported, tagged,
};
use alloy_consensus::Header;
use alloy_primitives::B256;

fn extend(arena: &mut ForkArena<Header>, parent: &Header, from: u64, to: u64) -> Vec<Header> {
    let mut parent = parent.clone();
    let mut blocks = Vec::new();
    for number in from..=to {
        let block = tagged(&parent, number, number);
        inserted(arena, block.clone());
        parent = block.clone();
        blocks.push(block);
    }
    blocks
}

#[test]
fn sibling_fork_keeps_the_first_seen_tip() {
    let genesis = header(0, B256::ZERO, 0);
    let mut arena = ForkArena::new(genesis.clone(), 64);
    let first = tagged(&genesis, 1, 1);
    assert_new(inserted(&mut arena, first.clone()), first.hash_slow(), 1);

    let mut tag = 2u64;
    let sibling = loop {
        let candidate = tagged(&genesis, 1, tag);
        if candidate.hash_slow() < first.hash_slow() {
            break candidate;
        }
        tag += 1;
        assert!(tag < 10_000, "no header hashed below the first tip");
    };

    assert_fork(
        inserted(&mut arena, sibling.clone()),
        sibling.hash_slow(),
        first.hash_slow(),
        1,
    );

    let extension = tagged(&first, 2, 9_000);
    assert_new(
        inserted(&mut arena, extension.clone()),
        extension.hash_slow(),
        2,
    );
}

#[test]
fn fork_then_a_quiet_side_chain_then_a_taller_reorg() {
    let genesis = header(0, B256::ZERO, 0);
    let mut arena = ForkArena::new(genesis.clone(), 64);
    let old_parent = tagged(&genesis, 1, 1);
    let old_tip = tagged(&old_parent, 2, 2);
    inserted(&mut arena, old_parent.clone());
    inserted(&mut arena, old_tip.clone());

    let fork = tagged(&genesis, 1, 5);
    assert_fork(
        inserted(&mut arena, fork.clone()),
        fork.hash_slow(),
        old_parent.hash_slow(),
        1,
    );

    let side = tagged(&fork, 2, 6);
    assert_quiet(inserted(&mut arena, side.clone()));

    let winner = tagged(&side, 3, 7);
    assert_reorg(
        inserted(&mut arena, winner.clone()),
        genesis.hash_slow(),
        &[old_parent.hash_slow(), old_tip.hash_slow()],
        &[fork.hash_slow(), side.hash_slow(), winner.hash_slow()],
    );
}

#[test]
fn provider_head_rewinds_along_the_same_chain() {
    let genesis = header(0, B256::ZERO, 0);
    let mut arena = ForkArena::new(genesis.clone(), 64);
    let ancestor = tagged(&genesis, 1, 1);
    let mid = tagged(&ancestor, 2, 2);
    let tip = tagged(&mid, 3, 3);
    inserted(&mut arena, ancestor.clone());
    inserted(&mut arena, mid.clone());
    inserted(&mut arena, tip.clone());

    assert_reorg(
        reported(&mut arena, ancestor.clone()),
        ancestor.hash_slow(),
        &[mid.hash_slow(), tip.hash_slow()],
        &[],
    );
}

#[test]
fn duplicate_block_is_idempotent() {
    let genesis = header(0, B256::ZERO, 0);
    let mut arena = ForkArena::new(genesis.clone(), 64);
    let block = tagged(&genesis, 1, 1);
    assert_new(inserted(&mut arena, block.clone()), block.hash_slow(), 1);
    assert_quiet(inserted(&mut arena, block.clone()));
    assert_quiet(reported(&mut arena, block.clone()));

    let sibling = tagged(&genesis, 1, 8);
    assert_fork(
        inserted(&mut arena, sibling.clone()),
        sibling.hash_slow(),
        block.hash_slow(),
        1,
    );
    assert_quiet(inserted(&mut arena, sibling));
}

#[test]
fn known_sibling_reported_as_head_switches_the_tip() {
    let genesis = header(0, B256::ZERO, 0);
    let mut arena = ForkArena::new(genesis.clone(), 64);
    let first = tagged(&genesis, 1, 1);
    inserted(&mut arena, first.clone());
    let sibling = tagged(&genesis, 1, 2);
    assert_fork(
        inserted(&mut arena, sibling.clone()),
        sibling.hash_slow(),
        first.hash_slow(),
        1,
    );

    let sibling_hash = sibling.hash_slow();
    assert_reorg(
        reported(&mut arena, sibling),
        genesis.hash_slow(),
        &[first.hash_slow()],
        &[sibling_hash],
    );
}

#[test]
fn provider_head_rewinds_to_a_pruned_ancestor() {
    let genesis = header(0, B256::ZERO, 0);
    let mut arena = ForkArena::new(genesis.clone(), 3);
    let canonical = extend(&mut arena, &genesis, 1, 5);
    arena.prune();

    assert_reorg(
        reported(&mut arena, canonical[0].clone()),
        canonical[0].hash_slow(),
        &[
            canonical[1].hash_slow(),
            canonical[2].hash_slow(),
            canonical[3].hash_slow(),
            canonical[4].hash_slow(),
        ],
        &[],
    );
}

#[test]
fn reinserted_pruned_parent_restores_the_fork() {
    let genesis = header(0, B256::ZERO, 0);
    let mut arena = ForkArena::new(genesis.clone(), 3);
    let canonical = extend(&mut arena, &genesis, 1, 5);
    arena.prune();

    assert_quiet(inserted(&mut arena, canonical[0].clone()));
    let sibling = tagged(&canonical[0], 2, 40);
    assert_fork(
        inserted(&mut arena, sibling.clone()),
        sibling.hash_slow(),
        canonical[1].hash_slow(),
        2,
    );
}
