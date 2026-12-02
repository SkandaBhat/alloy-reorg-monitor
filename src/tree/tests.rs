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
