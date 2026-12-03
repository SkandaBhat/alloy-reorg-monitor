use super::ForkArena;
use crate::events::ChainEvent;
use alloy_consensus::Header;
use alloy_primitives::{B256, U256};

pub(crate) fn header(number: u64, parent: B256, tag: u64) -> Header {
    Header {
        parent_hash: parent,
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
        timestamp: tag,
        extra_data: tag.to_be_bytes().to_vec().into(),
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

pub(crate) fn tagged(parent: &Header, number: u64, tag: u64) -> Header {
    header(number, parent.hash_slow(), tag)
}

pub(crate) fn inserted(arena: &mut ForkArena<Header>, header: Header) -> Option<ChainEvent> {
    let (event, gap) = arena.insert(header);
    assert!(gap.is_none(), "unexpected gap {gap:?}");
    event
}

pub(crate) fn reported(arena: &mut ForkArena<Header>, header: Header) -> Option<ChainEvent> {
    let (event, gap) = arena.observe_head(header);
    assert!(gap.is_none(), "unexpected gap {gap:?}");
    event
}

pub(crate) fn assert_new(event: Option<ChainEvent>, hash: B256, number: u64) {
    let Some(event) = event else {
        panic!("expected NewBlock {number} {hash}, got nothing");
    };
    assert_new_ref(&event, hash, number);
}

pub(crate) fn assert_new_ref(event: &ChainEvent, hash: B256, number: u64) {
    match event {
        ChainEvent::NewBlock {
            hash: got,
            number: got_number,
        } => {
            assert_eq!(*got, hash);
            assert_eq!(*got_number, number);
        }
        other => panic!("expected NewBlock {number} {hash}, got {other:?}"),
    }
}

pub(crate) fn assert_fork(event: Option<ChainEvent>, new: B256, competing: B256, number: u64) {
    let Some(event) = event else {
        panic!("expected Fork {new} competing with {competing}, got nothing");
    };
    assert_fork_ref(&event, new, competing, number);
}

pub(crate) fn assert_fork_ref(event: &ChainEvent, new: B256, competing: B256, number: u64) {
    match event {
        ChainEvent::Fork {
            new: got_new,
            competing: got_competing,
            number: got_number,
        } => {
            assert_eq!(*got_new, new);
            assert_eq!(*got_competing, competing);
            assert_eq!(*got_number, number);
        }
        other => panic!("expected Fork {new} competing with {competing}, got {other:?}"),
    }
}

pub(crate) fn assert_reorg(
    event: Option<ChainEvent>,
    ancestor: B256,
    old_chain: &[B256],
    new_chain: &[B256],
) {
    let Some(event) = event else {
        panic!("expected Reorg ancestor {ancestor}, got nothing");
    };
    assert_reorg_ref(&event, ancestor, old_chain, new_chain);
}

pub(crate) fn assert_reorg_ref(
    event: &ChainEvent,
    ancestor: B256,
    old_chain: &[B256],
    new_chain: &[B256],
) {
    match event {
        ChainEvent::Reorg {
            depth,
            old_tip,
            new_tip,
            ancestor: got_ancestor,
            old_chain: got_old,
            new_chain: got_new,
        } => {
            assert_eq!(*got_ancestor, ancestor, "ancestor");
            assert_eq!(got_old, old_chain, "old chain");
            assert_eq!(got_new, new_chain, "new chain");
            assert_eq!(*depth, old_chain.len(), "depth");
            assert_eq!(*old_tip, *old_chain.last().expect("old chain"), "old tip");
            if new_chain.is_empty() {
                assert_eq!(*new_tip, ancestor, "new tip");
            } else {
                assert_eq!(*new_tip, new_chain[new_chain.len() - 1], "new tip");
            }
        }
        other => panic!(
            "expected Reorg ancestor {ancestor} old {old_chain:?} new {new_chain:?}, got {other:?}"
        ),
    }
}

pub(crate) fn assert_quiet(event: Option<ChainEvent>) {
    assert!(event.is_none(), "expected no event, got {event:?}");
}
