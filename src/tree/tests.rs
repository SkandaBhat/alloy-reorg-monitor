use super::arena::*;
use crate::events::ChainEvent;
use alloy_consensus::Header;
use alloy_primitives::{B256, U256};

fn make_header(number: u64, parent_hash: B256) -> Header {
    Header {
        parent_hash,
        ommers_hash: B256::ZERO,
        beneficiary: Default::default(),
        state_root: B256::ZERO,
        transactions_root: B256::ZERO,
        receipts_root: B256::ZERO,
        logs_bloom: Default::default(),
        difficulty: U256::ZERO,
        number,
        gas_limit: 0,
        gas_used: 0,
        timestamp: 0,
        extra_data: Default::default(),
        mix_hash: B256::ZERO,
        nonce: Default::default(),
        base_fee_per_gas: None,
        withdrawals_root: None,
        blob_gas_used: None,
        excess_blob_gas: None,
        parent_beacon_block_root: None,
        requests_hash: None,
        block_access_list_hash: None,
        slot_number: None,
    }
}

#[test]
fn test_basic_chain() {
    let genesis = make_header(0, B256::ZERO);
    let mut arena = ForkArena::new(genesis.clone(), 10);

    let block1 = make_header(1, genesis.hash_slow());
    let (event, gaps) = arena.insert(block1.clone());

    assert!(gaps.is_empty());
    match event {
        Some(ChainEvent::NewBlock { number, .. }) => assert_eq!(number, 1),
        _ => panic!("Expected NewBlock event"),
    }

    let block2 = make_header(2, block1.hash_slow());
    let (event, gaps) = arena.insert(block2);

    assert!(gaps.is_empty());
    match event {
        Some(ChainEvent::NewBlock { number, .. }) => assert_eq!(number, 2),
        _ => panic!("Expected NewBlock event"),
    }
}

#[test]
fn test_fork_detection() {
    let genesis = make_header(0, B256::ZERO);
    let mut arena = ForkArena::new(genesis.clone(), 10);

    let block1 = make_header(1, genesis.hash_slow());
    arena.insert(block1.clone());

    let mut block1_alt = make_header(1, genesis.hash_slow());
    block1_alt.extra_data = vec![1u8].into();
    let (event, _) = arena.insert(block1_alt);

    match event {
        Some(ChainEvent::Fork { number, .. }) => assert_eq!(number, 1),
        _ => panic!("Expected Fork event"),
    }
}

#[test]
fn test_gap_detection() {
    let genesis = make_header(0, B256::ZERO);
    let mut arena = ForkArena::new(genesis.clone(), 10);

    let block1 = make_header(1, genesis.hash_slow());
    arena.insert(block1.clone());

    let block2_hash = B256::from([2u8; 32]);
    let block3 = make_header(3, block2_hash);
    let (event, gaps) = arena.insert(block3);

    assert!(event.is_none());
    assert_eq!(gaps.len(), 1);
    assert_eq!(gaps[0], block2_hash);
}

#[test]
fn test_pruning() {
    let genesis = make_header(0, B256::ZERO);
    let mut arena = ForkArena::new(genesis.clone(), 3);

    let mut parent_hash = genesis.hash_slow();
    for i in 1..=5 {
        let block = make_header(i, parent_hash);
        parent_hash = block.hash_slow();
        arena.insert(block);
    }

    arena.prune();
}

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

fn tagged(parent: &Header, number: u64, tag: u64) -> Header {
    let mut header = make_header(number, parent.hash_slow());
    header.timestamp = tag;
    header.extra_data = tag.to_be_bytes().to_vec().into();
    header
}

fn inserted(arena: &mut ForkArena<Header>, header: Header) -> Option<ChainEvent> {
    let (event, gaps) = arena.insert(header);
    assert!(gaps.is_empty(), "unexpected gap {gaps:?}");
    event
}

fn reported(arena: &mut ForkArena<Header>, header: Header) -> Option<ChainEvent> {
    let (event, gaps) = arena.observe_head(header);
    assert!(gaps.is_empty(), "unexpected gap {gaps:?}");
    event
}

fn assert_new(event: Option<ChainEvent>, hash: B256, number: u64) {
    match event {
        Some(ChainEvent::NewBlock {
            hash: got,
            number: got_number,
        }) => {
            assert_eq!(got, hash);
            assert_eq!(got_number, number);
        }
        other => panic!("expected NewBlock {number} {hash}, got {other:?}"),
    }
}

fn assert_fork(event: Option<ChainEvent>, new: B256, competing: B256, number: u64) {
    match event {
        Some(ChainEvent::Fork {
            new: got_new,
            competing: got_competing,
            number: got_number,
        }) => {
            assert_eq!(got_new, new);
            assert_eq!(got_competing, competing);
            assert_eq!(got_number, number);
        }
        other => panic!("expected Fork {new} competing with {competing}, got {other:?}"),
    }
}

fn assert_reorg(event: Option<ChainEvent>, ancestor: B256, old_chain: &[B256], new_chain: &[B256]) {
    match event {
        Some(ChainEvent::Reorg {
            depth,
            old_tip,
            new_tip,
            ancestor: got_ancestor,
            old_chain: got_old,
            new_chain: got_new,
        }) => {
            assert_eq!(got_ancestor, ancestor, "ancestor");
            assert_eq!(got_old, old_chain, "old chain");
            assert_eq!(got_new, new_chain, "new chain");
            assert_eq!(depth, old_chain.len(), "depth");
            assert_eq!(old_tip, old_chain[old_chain.len() - 1], "old tip");
            if new_chain.is_empty() {
                assert_eq!(new_tip, ancestor, "new tip");
            } else {
                assert_eq!(new_tip, new_chain[new_chain.len() - 1], "new tip");
            }
        }
        other => panic!(
            "expected Reorg ancestor {ancestor} old {old_chain:?} new {new_chain:?}, got {other:?}"
        ),
    }
}

fn assert_quiet(event: Option<ChainEvent>) {
    assert!(event.is_none(), "expected no event, got {event:?}");
}

#[test]
fn sibling_fork_keeps_the_first_seen_tip() {
    let genesis = make_header(0, B256::ZERO);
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
fn one_block_reorg_when_the_provider_head_switches() {
    let genesis = make_header(0, B256::ZERO);
    let mut arena = ForkArena::new(genesis.clone(), 64);
    let parent = tagged(&genesis, 1, 1);
    let old = tagged(&parent, 2, 2);
    inserted(&mut arena, parent.clone());
    inserted(&mut arena, old.clone());

    let new = tagged(&parent, 2, 3);
    assert_reorg(
        reported(&mut arena, new.clone()),
        parent.hash_slow(),
        &[old.hash_slow()],
        &[new.hash_slow()],
    );
}

#[test]
fn three_block_reorg() {
    let genesis = make_header(0, B256::ZERO);
    let mut arena = ForkArena::new(genesis.clone(), 64);
    let mut parent = genesis.clone();
    let mut canonical = Vec::new();
    for (number, tag) in [(1u64, 1u64), (2, 2), (3, 3), (4, 4)] {
        let block = tagged(&parent, number, tag);
        inserted(&mut arena, block.clone());
        parent = block.clone();
        canonical.push(block);
    }

    let mut side_parent = canonical[0].clone();
    let mut side = Vec::new();
    for (number, tag) in [(2u64, 20u64), (3, 21), (4, 22), (5, 23)] {
        let block = tagged(&side_parent, number, tag);
        let event = inserted(&mut arena, block.clone());
        side.push(block.clone());
        side_parent = block;
        if side.len() == 1 {
            assert_fork(event, side[0].hash_slow(), canonical[1].hash_slow(), 2);
        } else if side.len() < 4 {
            assert_quiet(event);
        } else {
            assert_reorg(
                event,
                canonical[0].hash_slow(),
                &[
                    canonical[1].hash_slow(),
                    canonical[2].hash_slow(),
                    canonical[3].hash_slow(),
                ],
                &[
                    side[0].hash_slow(),
                    side[1].hash_slow(),
                    side[2].hash_slow(),
                    side[3].hash_slow(),
                ],
            );
        }
    }
}

#[test]
fn reorg_to_a_longer_chain() {
    let genesis = make_header(0, B256::ZERO);
    let mut arena = ForkArena::new(genesis.clone(), 64);
    let old = tagged(&genesis, 1, 1);
    inserted(&mut arena, old.clone());
    let fork = tagged(&genesis, 1, 2);
    assert_fork(
        inserted(&mut arena, fork.clone()),
        fork.hash_slow(),
        old.hash_slow(),
        1,
    );

    let winner = tagged(&fork, 2, 3);
    assert_reorg(
        inserted(&mut arena, winner.clone()),
        genesis.hash_slow(),
        &[old.hash_slow()],
        &[fork.hash_slow(), winner.hash_slow()],
    );

    let extension = tagged(&winner, 3, 4);
    assert_new(
        inserted(&mut arena, extension.clone()),
        extension.hash_slow(),
        3,
    );
}

#[test]
fn reorg_to_a_shorter_chain() {
    let genesis = make_header(0, B256::ZERO);
    let mut arena = ForkArena::new(genesis.clone(), 64);
    let ancestor = tagged(&genesis, 1, 1);
    let kept = tagged(&ancestor, 2, 2);
    let dropped_mid = tagged(&kept, 3, 3);
    let old_tip = tagged(&dropped_mid, 4, 4);
    let kept_hash = kept.hash_slow();
    let mid_hash = dropped_mid.hash_slow();
    inserted(&mut arena, ancestor.clone());
    inserted(&mut arena, kept);
    inserted(&mut arena, dropped_mid);
    inserted(&mut arena, old_tip.clone());

    let new_tip = tagged(&ancestor, 2, 20);
    assert_reorg(
        reported(&mut arena, new_tip.clone()),
        ancestor.hash_slow(),
        &[kept_hash, mid_hash, old_tip.hash_slow()],
        &[new_tip.hash_slow()],
    );
}

#[test]
fn provider_head_rewinds_along_the_same_chain() {
    let genesis = make_header(0, B256::ZERO);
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
    let genesis = make_header(0, B256::ZERO);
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

    let extension = tagged(&block, 2, 2);
    assert_new(
        inserted(&mut arena, extension.clone()),
        extension.hash_slow(),
        2,
    );
}

#[test]
fn provider_head_that_extends_the_tip_is_a_new_block() {
    let genesis = make_header(0, B256::ZERO);
    let mut arena = ForkArena::new(genesis.clone(), 64);
    let parent = tagged(&genesis, 1, 1);
    inserted(&mut arena, parent.clone());

    let head = tagged(&parent, 2, 2);
    assert_new(reported(&mut arena, head.clone()), head.hash_slow(), 2);
    assert_quiet(reported(&mut arena, head));
}

#[test]
fn gap_parent_insert_then_head_extends_the_same_chain() {
    let genesis = make_header(0, B256::ZERO);
    let mut arena = ForkArena::new(genesis.clone(), 64);
    let tip = tagged(&genesis, 1, 1);
    inserted(&mut arena, tip.clone());

    let parent = tagged(&tip, 2, 2);
    let head = tagged(&parent, 3, 3);
    let (event, gaps) = arena.observe_head(head.clone());
    assert_quiet(event);
    assert_eq!(gaps.as_slice(), &[parent.hash_slow()]);

    assert_new(inserted(&mut arena, parent.clone()), parent.hash_slow(), 2);
    assert_new(reported(&mut arena, head.clone()), head.hash_slow(), 3);
    assert_quiet(inserted(&mut arena, parent));
    assert_quiet(reported(&mut arena, head));
}

#[test]
fn gap_parent_sibling_then_provider_head_reorgs_once() {
    let genesis = make_header(0, B256::ZERO);
    let mut arena = ForkArena::new(genesis.clone(), 64);
    let canonical = tagged(&genesis, 1, 1);
    let old_tip = tagged(&canonical, 2, 2);
    inserted(&mut arena, canonical.clone());
    inserted(&mut arena, old_tip.clone());

    let side_parent = tagged(&genesis, 1, 5);
    let head = tagged(&side_parent, 2, 6);
    let (event, gaps) = arena.observe_head(head.clone());
    assert_quiet(event);
    assert_eq!(gaps.as_slice(), &[side_parent.hash_slow()]);

    assert_fork(
        inserted(&mut arena, side_parent.clone()),
        side_parent.hash_slow(),
        canonical.hash_slow(),
        1,
    );
    assert_reorg(
        reported(&mut arena, head.clone()),
        genesis.hash_slow(),
        &[canonical.hash_slow(), old_tip.hash_slow()],
        &[side_parent.hash_slow(), head.hash_slow()],
    );
    assert_quiet(reported(&mut arena, head.clone()));
    assert_quiet(inserted(&mut arena, head));
    assert_quiet(inserted(&mut arena, side_parent));
}

#[test]
fn taller_gap_parent_reorgs_and_the_following_head_is_new() {
    let genesis = make_header(0, B256::ZERO);
    let mut arena = ForkArena::new(genesis.clone(), 64);
    let canonical = tagged(&genesis, 1, 1);
    inserted(&mut arena, canonical.clone());

    let side = tagged(&genesis, 1, 4);
    let mid = tagged(&side, 2, 5);
    let head = tagged(&mid, 3, 6);

    let (event, gaps) = arena.observe_head(head.clone());
    assert_quiet(event);
    assert_eq!(gaps.as_slice(), &[mid.hash_slow()]);

    let (event, gaps) = arena.insert(mid.clone());
    assert_quiet(event);
    assert_eq!(gaps.as_slice(), &[side.hash_slow()]);

    assert_fork(
        inserted(&mut arena, side.clone()),
        side.hash_slow(),
        canonical.hash_slow(),
        1,
    );
    assert_reorg(
        inserted(&mut arena, mid.clone()),
        genesis.hash_slow(),
        &[canonical.hash_slow()],
        &[side.hash_slow(), mid.hash_slow()],
    );
    assert_new(reported(&mut arena, head.clone()), head.hash_slow(), 3);
    assert_quiet(reported(&mut arena, head));
}

#[test]
fn known_sibling_reported_as_head_switches_the_tip() {
    let genesis = make_header(0, B256::ZERO);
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
    assert_quiet(inserted(&mut arena, sibling.clone()));

    assert_reorg(
        reported(&mut arena, sibling.clone()),
        genesis.hash_slow(),
        &[first.hash_slow()],
        &[sibling.hash_slow()],
    );
    assert_quiet(reported(&mut arena, sibling.clone()));
    assert_quiet(inserted(&mut arena, sibling.clone()));

    assert_reorg(
        reported(&mut arena, first.clone()),
        genesis.hash_slow(),
        &[sibling.hash_slow()],
        &[first.hash_slow()],
    );
    assert_quiet(inserted(&mut arena, first));
}

#[test]
fn fork_later_becomes_reorg() {
    let genesis = make_header(0, B256::ZERO);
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
fn reorg_after_prune_names_the_dropped_ancestor() {
    let genesis = make_header(0, B256::ZERO);
    let mut arena = ForkArena::new(genesis.clone(), 3);
    let mut parent = genesis;
    let mut canonical = Vec::new();
    for number in 1..=5 {
        let block = tagged(&parent, number, number);
        inserted(&mut arena, block.clone());
        parent = block.clone();
        canonical.push(block);
    }

    let sibling = tagged(&canonical[0], 2, 20);
    assert_fork(
        inserted(&mut arena, sibling.clone()),
        sibling.hash_slow(),
        canonical[1].hash_slow(),
        2,
    );

    arena.prune();
    assert_reorg(
        reported(&mut arena, sibling.clone()),
        canonical[0].hash_slow(),
        &[
            canonical[1].hash_slow(),
            canonical[2].hash_slow(),
            canonical[3].hash_slow(),
            canonical[4].hash_slow(),
        ],
        &[sibling.hash_slow()],
    );
}

#[test]
fn provider_head_rewinds_to_a_pruned_ancestor() {
    let genesis = make_header(0, B256::ZERO);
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
fn pruned_ancestor_in_the_middle_of_the_new_chain() {
    let genesis = make_header(0, B256::ZERO);
    let mut arena = ForkArena::new(genesis.clone(), 3);
    let canonical = extend(&mut arena, &genesis, 1, 5);
    arena.prune();

    assert_quiet(inserted(&mut arena, canonical[0].clone()));
    let child = tagged(&canonical[0], 2, 30);
    assert_reorg(
        reported(&mut arena, child.clone()),
        canonical[0].hash_slow(),
        &[
            canonical[1].hash_slow(),
            canonical[2].hash_slow(),
            canonical[3].hash_slow(),
            canonical[4].hash_slow(),
        ],
        &[child.hash_slow()],
    );
}

#[test]
fn reinserted_pruned_parent_restores_the_fork() {
    let genesis = make_header(0, B256::ZERO);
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
