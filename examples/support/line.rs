use alloy_primitives::B256;
use alloy_reorg_monitor::ChainEvent;

pub fn chain_event_line(event: &ChainEvent) -> String {
    match event {
        ChainEvent::NewBlock { hash, number } => format!("new block {number} {hash}"),
        ChainEvent::Fork {
            new,
            competing,
            number,
        } => format!("fork {number} new {new} competing {competing}"),
        ChainEvent::Reorg {
            depth,
            ancestor,
            old_chain,
            new_chain,
            ..
        } => format!(
            "reorg depth {depth} ancestor {ancestor} old_chain [{}] new_chain [{}]",
            hash_list(old_chain),
            hash_list(new_chain)
        ),
        ChainEvent::DeepReorg {
            number,
            lookback,
            old_tip,
            new_tip,
        } => format!("deep reorg {number} lookback {lookback} old_tip {old_tip} new_tip {new_tip}"),
        ChainEvent::FeedEnded => "feed ended".to_string(),
        _ => format!("{event:?}"),
    }
}

fn hash_list(hashes: &[B256]) -> String {
    hashes
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join(" ")
}
