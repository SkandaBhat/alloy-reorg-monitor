use crate::{
    error::ReorgError,
    events::ChainEvent,
    tree::{ForkArena, HeaderHash},
};
use alloy_consensus::BlockHeader;
use alloy_network::BlockResponse;
use alloy_primitives::B256;
use alloy_transport::{TransportError, TransportErrorKind};
use std::marker::PhantomData;

pub(crate) trait ParentSource {
    type Header: BlockHeader + HeaderHash + Clone + Send + Sync + 'static;

    fn fetch(
        &self,
        hash: B256,
    ) -> impl std::future::Future<Output = Result<Option<Self::Header>, TransportError>> + Send;
}

#[derive(Debug)]
pub(crate) enum GapOutcome {
    Connected {
        events: Vec<ChainEvent>,
    },
    Reseeded {
        error: ReorgError,
        event: ChainEvent,
    },
}

pub(crate) async fn connect<S>(
    arena: &mut ForkArena<S::Header>,
    head: S::Header,
    source: &S,
    lookback: usize,
) -> Result<GapOutcome, ReorgError>
where
    S: ParentSource,
{
    let (event, gaps) = arena.observe_head(head.clone());
    if gaps.is_empty() {
        return Ok(GapOutcome::Connected {
            events: event.into_iter().collect(),
        });
    }
    if lookback == 0 {
        return Ok(reseed(arena, head, lookback));
    }

    let floor = head.number().saturating_sub(lookback as u64);
    let mut next = gaps[0];
    let mut fetched = Vec::new();

    while fetched.len() < lookback {
        let header = match source.fetch(next).await {
            Ok(Some(header)) => header,
            Ok(None) => {
                return Err(ReorgError::Provider(TransportErrorKind::custom_str(
                    "parent block not found",
                )));
            }
            Err(error) => return Err(ReorgError::Provider(error)),
        };
        if header.number() < floor {
            return Ok(reseed(arena, head, lookback));
        }
        let parent = header.parent_hash();
        let on_floor = header.number() == floor;
        fetched.push(header);
        if arena.contains(parent) {
            return Ok(apply(arena, fetched, head));
        }
        if on_floor {
            return Ok(reseed(arena, head, lookback));
        }
        next = parent;
    }

    Ok(reseed(arena, head, lookback))
}

fn apply<H>(arena: &mut ForkArena<H>, fetched: Vec<H>, head: H) -> GapOutcome
where
    H: Clone + BlockHeader + HeaderHash,
{
    let mut events = Vec::new();
    for header in fetched.into_iter().rev() {
        record(&mut events, arena.insert(header));
    }
    record(&mut events, arena.observe_head(head));
    GapOutcome::Connected { events }
}

fn record(
    events: &mut Vec<ChainEvent>,
    observed: (Option<ChainEvent>, smallvec::SmallVec<[B256; 8]>),
) {
    let (event, gaps) = observed;
    debug_assert!(
        gaps.is_empty(),
        "filled parent is still disconnected: {gaps:?}"
    );
    if let Some(event) = event {
        events.push(event);
    }
}

fn reseed<H>(arena: &mut ForkArena<H>, head: H, lookback: usize) -> GapOutcome
where
    H: Clone + BlockHeader + HeaderHash,
{
    let old_tip = arena.canonical_tip();
    let new_tip = head.hash();
    let number = head.number();
    let error = ReorgError::DeepReorg {
        head: new_tip,
        number,
        lookback,
    };
    let event = ChainEvent::DeepReorg {
        old_tip,
        new_tip,
        number,
        lookback,
    };
    *arena = ForkArena::new(head, lookback);
    GapOutcome::Reseeded { error, event }
}

pub(crate) struct ProviderHeaders<P, N> {
    provider: P,
    _network: PhantomData<N>,
}

impl<P, N> ProviderHeaders<P, N> {
    pub(crate) fn new(provider: P) -> Self {
        Self {
            provider,
            _network: PhantomData,
        }
    }
}

impl<P, N> ParentSource for ProviderHeaders<P, N>
where
    P: alloy_provider::Provider<N> + Clone + Send + 'static,
    N: alloy_network::Network + Send + Sync + 'static,
    N::HeaderResponse: BlockHeader + HeaderHash + Clone + Send + Sync + 'static,
{
    type Header = N::HeaderResponse;

    fn fetch(
        &self,
        hash: B256,
    ) -> impl std::future::Future<Output = Result<Option<Self::Header>, TransportError>> + Send
    {
        let provider = self.provider.clone();
        async move {
            let block = provider.get_block_by_hash(hash).await?;
            Ok(block.map(|block| block.header().clone()))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloy_consensus::Header;
    use alloy_primitives::U256;
    use std::collections::HashMap;
    use std::sync::Mutex;

    struct MapSource {
        blocks: HashMap<B256, Header>,
        fetched: Mutex<Vec<B256>>,
    }

    impl MapSource {
        fn new(headers: impl IntoIterator<Item = Header>) -> Self {
            let blocks = headers
                .into_iter()
                .map(|header| (header.hash_slow(), header))
                .collect();
            Self {
                blocks,
                fetched: Mutex::new(Vec::new()),
            }
        }

        fn fetched(&self) -> Vec<B256> {
            self.fetched.lock().expect("fetch log").clone()
        }
    }

    impl ParentSource for MapSource {
        type Header = Header;

        async fn fetch(&self, hash: B256) -> Result<Option<Header>, TransportError> {
            self.fetched.lock().expect("fetch log").push(hash);
            Ok(self.blocks.get(&hash).cloned())
        }
    }

    struct FailingSource;

    impl ParentSource for FailingSource {
        type Header = Header;

        async fn fetch(&self, _hash: B256) -> Result<Option<Header>, TransportError> {
            Err(TransportErrorKind::custom_str("timed out"))
        }
    }

    struct EmptySource;

    impl ParentSource for EmptySource {
        type Header = Header;

        async fn fetch(&self, _hash: B256) -> Result<Option<Header>, TransportError> {
            Ok(None)
        }
    }

    fn tagged(number: u64, parent: B256, tag: u64) -> Header {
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

    fn line(parent: &Header, tags: &[u64]) -> Vec<Header> {
        let mut parent = parent.clone();
        let mut out = Vec::new();
        for tag in tags {
            let block = tagged(parent.number + 1, parent.hash_slow(), *tag);
            parent = block.clone();
            out.push(block);
        }
        out
    }

    fn store(arena: &mut ForkArena<Header>, headers: &[Header]) {
        for header in headers {
            let (event, gaps) = arena.insert(header.clone());
            assert!(gaps.is_empty(), "setup gap {gaps:?} after {event:?}");
        }
    }

    fn events_of(outcome: GapOutcome) -> Vec<ChainEvent> {
        match outcome {
            GapOutcome::Connected { events } => events,
            GapOutcome::Reseeded { error, .. } => panic!("expected connected chain, got {error}"),
        }
    }

    fn assert_new(event: &ChainEvent, hash: B256, number: u64) {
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

    fn assert_fork(event: &ChainEvent, new: B256, competing: B256, number: u64) {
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
            other => panic!("expected Fork {new} vs {competing}, got {other:?}"),
        }
    }

    fn assert_reorg(event: &ChainEvent, ancestor: B256, old_chain: &[B256], new_chain: &[B256]) {
        match event {
            ChainEvent::Reorg {
                depth,
                old_tip,
                new_tip,
                ancestor: got_ancestor,
                old_chain: got_old,
                new_chain: got_new,
            } => {
                assert_eq!(*got_ancestor, ancestor);
                assert_eq!(got_old, old_chain);
                assert_eq!(got_new, new_chain);
                assert_eq!(*depth, old_chain.len());
                assert_eq!(*old_tip, old_chain[old_chain.len() - 1]);
                assert_eq!(*new_tip, new_chain[new_chain.len() - 1]);
            }
            other => panic!("expected Reorg ancestor {ancestor}, got {other:?}"),
        }
    }

    fn assert_deep(outcome: GapOutcome, old_tip: B256, head: &Header, lookback: usize) {
        match outcome {
            GapOutcome::Reseeded {
                error:
                    ReorgError::DeepReorg {
                        head: got,
                        number,
                        lookback: got_lookback,
                    },
                event:
                    ChainEvent::DeepReorg {
                        old_tip: got_old,
                        new_tip,
                        number: event_number,
                        lookback: event_lookback,
                    },
            } => {
                assert_eq!(got, head.hash_slow());
                assert_eq!(number, head.number());
                assert_eq!(got_lookback, lookback);
                assert_eq!(got_old, old_tip);
                assert_eq!(new_tip, head.hash_slow());
                assert_eq!(event_number, head.number());
                assert_eq!(event_lookback, lookback);
            }
            other => panic!("expected DeepReorg, got {other:?}"),
        }
    }

    fn canonical(lookback: usize) -> (ForkArena<Header>, Header, Vec<Header>) {
        let root = tagged(10, B256::from([0x11; 32]), 10);
        let mut arena = ForkArena::new(root.clone(), lookback);
        let blocks = line(&root, &[11, 12, 13]);
        store(&mut arena, &blocks);
        (arena, root, blocks)
    }

    #[tokio::test]
    async fn connected_head_does_not_fetch() {
        let (mut arena, root, _) = canonical(8);
        let parent = line(&root, &[11, 12, 13]).pop().expect("tip");
        let head = line(&parent, &[14]).pop().expect("head");
        let source = MapSource::new([]);
        let events = events_of(
            connect(&mut arena, head.clone(), &source, 8)
                .await
                .expect("provider ok"),
        );
        assert!(
            source.fetched().is_empty(),
            "fetched {:?}",
            source.fetched()
        );
        assert_eq!(events.len(), 1);
        assert_new(&events[0], head.hash_slow(), 14);
    }

    #[tokio::test]
    async fn duplicate_head_is_quiet() {
        let (mut arena, _root, blocks) = canonical(8);
        let head = blocks[2].clone();
        let source = MapSource::new([]);
        let events = events_of(
            connect(&mut arena, head, &source, 8)
                .await
                .expect("provider ok"),
        );
        assert!(events.is_empty());
        assert!(source.fetched().is_empty());
    }

    #[tokio::test]
    async fn gap_of_one_missing_block_extends_the_chain() {
        let (mut arena, _root, blocks) = canonical(8);
        let tip = &blocks[2];
        let missing = line(tip, &[14]);
        let head = line(&missing[0], &[15]).pop().expect("head");
        let source = MapSource::new(missing.clone());
        let events = events_of(
            connect(&mut arena, head.clone(), &source, 8)
                .await
                .expect("provider ok"),
        );
        assert_eq!(source.fetched(), vec![missing[0].hash_slow()]);
        assert_eq!(events.len(), 2);
        assert_new(&events[0], missing[0].hash_slow(), 14);
        assert_new(&events[1], head.hash_slow(), 15);
    }

    #[tokio::test]
    async fn gap_of_n_missing_blocks_is_inserted_oldest_first() {
        let (mut arena, _root, blocks) = canonical(8);
        let tip = &blocks[2];
        let missing = line(tip, &[14, 15, 16]);
        let head = line(&missing[2], &[17]).pop().expect("head");
        let source = MapSource::new(missing.clone());
        let events = events_of(
            connect(&mut arena, head.clone(), &source, 8)
                .await
                .expect("provider ok"),
        );
        assert_eq!(
            source.fetched(),
            vec![
                missing[2].hash_slow(),
                missing[1].hash_slow(),
                missing[0].hash_slow(),
            ]
        );
        assert_eq!(events.len(), 4);
        assert_new(&events[0], missing[0].hash_slow(), 14);
        assert_new(&events[1], missing[1].hash_slow(), 15);
        assert_new(&events[2], missing[2].hash_slow(), 16);
        assert_new(&events[3], head.hash_slow(), 17);
    }

    #[tokio::test]
    async fn gap_fill_reveals_a_reorg() {
        let (mut arena, root, blocks) = canonical(8);
        let side = line(&root, &[21, 22]);
        let head = line(&side[1], &[23]).pop().expect("head");
        let source = MapSource::new(side.clone());
        let events = events_of(
            connect(&mut arena, head.clone(), &source, 8)
                .await
                .expect("provider ok"),
        );
        assert_eq!(events.len(), 2);
        assert_fork(&events[0], side[0].hash_slow(), blocks[0].hash_slow(), 11);
        assert_reorg(
            &events[1],
            root.hash_slow(),
            &[
                blocks[0].hash_slow(),
                blocks[1].hash_slow(),
                blocks[2].hash_slow(),
            ],
            &[side[0].hash_slow(), side[1].hash_slow(), head.hash_slow()],
        );
    }

    #[tokio::test]
    async fn reorg_one_inside_the_window_connects() {
        let (mut arena, _root, blocks) = canonical(3);
        let ancestor = &blocks[0];
        let side = line(ancestor, &[22]);
        let head = line(&side[0], &[23]).pop().expect("head");
        assert_eq!(head.number(), 13);
        let source = MapSource::new(side.clone());
        let events = events_of(
            connect(&mut arena, head.clone(), &source, 3)
                .await
                .expect("provider ok"),
        );
        assert_eq!(source.fetched(), vec![side[0].hash_slow()]);
        assert_eq!(events.len(), 2);
        assert_fork(&events[0], side[0].hash_slow(), blocks[1].hash_slow(), 12);
        assert_reorg(
            &events[1],
            ancestor.hash_slow(),
            &[blocks[1].hash_slow(), blocks[2].hash_slow()],
            &[side[0].hash_slow(), head.hash_slow()],
        );
    }

    #[tokio::test]
    async fn reorg_exactly_at_the_window_connects() {
        let (mut arena, root, blocks) = canonical(3);
        let side = line(&root, &[21, 22]);
        let head = line(&side[1], &[23]).pop().expect("head");
        assert_eq!(head.number() - 3, root.number());
        let source = MapSource::new(side.clone());
        let events = events_of(
            connect(&mut arena, head.clone(), &source, 3)
                .await
                .expect("provider ok"),
        );
        assert_eq!(
            source.fetched(),
            vec![side[1].hash_slow(), side[0].hash_slow()]
        );
        assert!(!source.fetched().contains(&root.hash_slow()));
        assert_eq!(events.len(), 2);
        assert_fork(&events[0], side[0].hash_slow(), blocks[0].hash_slow(), 11);
        assert_reorg(
            &events[1],
            root.hash_slow(),
            &[
                blocks[0].hash_slow(),
                blocks[1].hash_slow(),
                blocks[2].hash_slow(),
            ],
            &[side[0].hash_slow(), side[1].hash_slow(), head.hash_slow()],
        );
    }

    #[tokio::test]
    async fn reorg_beyond_the_window_reseeds_from_the_head() {
        let (mut arena, _root, blocks) = canonical(3);
        let outside = tagged(9, B256::from([0x22; 32]), 9);
        let side = line(&outside, &[20, 21, 22]);
        let head = line(&side[2], &[23]).pop().expect("head");
        assert_eq!(head.number(), 13);
        assert_eq!(side[0].number(), 10, "boundary header");
        let mut known = side.clone();
        known.push(outside.clone());
        let source = MapSource::new(known);
        let outcome = connect(&mut arena, head.clone(), &source, 3)
            .await
            .expect("provider ok");
        assert_deep(outcome, blocks[2].hash_slow(), &head, 3);
        assert_eq!(
            source.fetched(),
            vec![
                side[2].hash_slow(),
                side[1].hash_slow(),
                side[0].hash_slow(),
            ]
        );
        assert!(
            !source.fetched().contains(&outside.hash_slow()),
            "walked past the window: {:?}",
            source.fetched()
        );

        let again = events_of(
            connect(&mut arena, head.clone(), &MapSource::new([]), 3)
                .await
                .expect("provider ok"),
        );
        assert!(again.is_empty(), "reseeded head seen again: {again:?}");

        let extension = line(&head, &[24]).pop().expect("extension");
        let source = MapSource::new([]);
        let events = events_of(
            connect(&mut arena, extension.clone(), &source, 3)
                .await
                .expect("provider ok"),
        );
        assert!(source.fetched().is_empty());
        assert_eq!(events.len(), 1);
        assert_new(&events[0], extension.hash_slow(), 14);
    }

    #[tokio::test]
    async fn provider_timeout_does_not_reseed() {
        let (mut arena, _root, blocks) = canonical(8);
        let tip = &blocks[2];
        let missing = line(tip, &[14]);
        let head = line(&missing[0], &[15]).pop().expect("head");
        let error = connect(&mut arena, head, &FailingSource, 8)
            .await
            .expect_err("timeout");
        assert!(matches!(error, ReorgError::Provider(_)));

        let next = line(tip, &[30]).pop().expect("next");
        let events = events_of(
            connect(&mut arena, next.clone(), &FailingSource, 8)
                .await
                .expect("parent is stored"),
        );
        assert_eq!(events.len(), 1);
        assert_new(&events[0], next.hash_slow(), 14);
    }

    #[tokio::test]
    async fn missing_parent_block_does_not_reseed() {
        let (mut arena, _root, blocks) = canonical(8);
        let tip = &blocks[2];
        let missing = line(tip, &[14]);
        let head = line(&missing[0], &[15]).pop().expect("head");
        let error = connect(&mut arena, head, &EmptySource, 8)
            .await
            .expect_err("missing block");
        assert!(matches!(error, ReorgError::Provider(_)));

        let next = line(tip, &[31]).pop().expect("next");
        let events = events_of(
            connect(&mut arena, next.clone(), &EmptySource, 8)
                .await
                .expect("parent is stored"),
        );
        assert_eq!(events.len(), 1);
        assert_new(&events[0], next.hash_slow(), 14);
    }

    #[tokio::test]
    async fn zero_lookback_is_beyond_the_window_without_a_fetch() {
        let (mut arena, _root, blocks) = canonical(0);
        let tip = &blocks[2];
        let missing = line(tip, &[14]);
        let head = line(&missing[0], &[15]).pop().expect("head");
        let outcome = connect(&mut arena, head.clone(), &FailingSource, 0)
            .await
            .expect("no fetch");
        assert_deep(outcome, blocks[2].hash_slow(), &head, 0);

        let extension = line(&head, &[16]).pop().expect("extension");
        let events = events_of(
            connect(&mut arena, extension.clone(), &FailingSource, 0)
                .await
                .expect("parent is the reseeded head"),
        );
        assert_eq!(events.len(), 1);
        assert_new(&events[0], extension.hash_slow(), 16);
    }

    #[tokio::test]
    async fn pruned_sibling_reorg_does_not_fetch() {
        let genesis = tagged(0, B256::ZERO, 0);
        let mut arena = ForkArena::new(genesis.clone(), 3);
        let canonical = line(&genesis, &[1, 2, 3, 4, 5]);
        store(&mut arena, &canonical);
        let sibling = tagged(2, canonical[0].hash_slow(), 20);
        store(&mut arena, std::slice::from_ref(&sibling));
        arena.prune();

        let source = MapSource::new([]);
        let events = events_of(
            connect(&mut arena, sibling.clone(), &source, 3)
                .await
                .expect("provider ok"),
        );
        assert!(
            source.fetched().is_empty(),
            "fetched {:?}",
            source.fetched()
        );
        assert_eq!(events.len(), 1);
        assert_reorg(
            &events[0],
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

    #[tokio::test]
    async fn pruned_parent_is_fetched_and_named() {
        let genesis = tagged(0, B256::ZERO, 0);
        let mut arena = ForkArena::new(genesis.clone(), 3);
        let canonical = line(&genesis, &[1, 2, 3, 4, 5]);
        store(&mut arena, &canonical);
        arena.prune();

        let sibling = tagged(2, canonical[0].hash_slow(), 20);
        let source = MapSource::new([canonical[0].clone()]);
        let events = events_of(
            connect(&mut arena, sibling.clone(), &source, 3)
                .await
                .expect("provider ok"),
        );
        assert_eq!(source.fetched(), vec![canonical[0].hash_slow()]);
        assert_eq!(events.len(), 1);
        assert_reorg(
            &events[0],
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

    #[tokio::test]
    async fn stored_genesis_below_the_floor_connects() {
        let lookback = 3;
        let genesis = tagged(0, B256::ZERO, 0);
        let mut arena = ForkArena::new(genesis.clone(), lookback);
        let canonical = line(&genesis, &[1, 2, 3, 4]);
        store(&mut arena, &canonical);

        let side = line(&genesis, &[11, 12, 13]);
        let head = line(&side[2], &[14]).pop().expect("head");
        assert_eq!(head.number(), 4);
        let source = MapSource::new(side.clone());
        let events = events_of(
            connect(&mut arena, head.clone(), &source, lookback)
                .await
                .expect("provider ok"),
        );
        assert_eq!(
            source.fetched(),
            vec![
                side[2].hash_slow(),
                side[1].hash_slow(),
                side[0].hash_slow(),
            ]
        );
        assert!(
            !source.fetched().contains(&genesis.hash_slow()),
            "fetched {:?}",
            source.fetched()
        );
        assert_eq!(events.len(), 2);
        assert_fork(&events[0], side[0].hash_slow(), canonical[0].hash_slow(), 1);
        assert_reorg(
            &events[1],
            genesis.hash_slow(),
            &[
                canonical[0].hash_slow(),
                canonical[1].hash_slow(),
                canonical[2].hash_slow(),
                canonical[3].hash_slow(),
            ],
            &[
                side[0].hash_slow(),
                side[1].hash_slow(),
                side[2].hash_slow(),
                head.hash_slow(),
            ],
        );
    }

    #[tokio::test]
    async fn pruned_genesis_below_the_floor_names_genesis() {
        let lookback = 3;
        let genesis = tagged(0, B256::ZERO, 0);
        let mut arena = ForkArena::new(genesis.clone(), lookback);
        let canonical = line(&genesis, &[1, 2, 3, 4, 5]);
        store(&mut arena, &canonical);
        arena.prune();

        let side = line(&genesis, &[21, 22, 23]);
        let head = line(&side[2], &[24]).pop().expect("head");
        assert_eq!(head.number(), 4);
        let source = MapSource::new(side.clone());
        let events = events_of(
            connect(&mut arena, head.clone(), &source, lookback)
                .await
                .expect("provider ok"),
        );
        assert_eq!(events.len(), 1);
        assert_reorg(
            &events[0],
            genesis.hash_slow(),
            &[
                canonical[1].hash_slow(),
                canonical[2].hash_slow(),
                canonical[3].hash_slow(),
                canonical[4].hash_slow(),
            ],
            &[
                side[0].hash_slow(),
                side[1].hash_slow(),
                side[2].hash_slow(),
                head.hash_slow(),
            ],
        );

        let child = line(&head, &[25]).pop().expect("child");
        let events = events_of(
            connect(&mut arena, child.clone(), &MapSource::new([]), lookback)
                .await
                .expect("provider ok"),
        );
        assert_eq!(events.len(), 1);
        assert_new(&events[0], child.hash_slow(), 5);
    }

    #[tokio::test]
    async fn taller_side_chain_moves_the_tip_before_the_head() {
        let (mut arena, root, blocks) = canonical(8);
        let side = line(&root, &[21, 22, 23, 24]);
        let head = line(&side[3], &[25]).pop().expect("head");
        assert_eq!(head.number(), 15);
        let source = MapSource::new(side.clone());
        let events = events_of(
            connect(&mut arena, head.clone(), &source, 8)
                .await
                .expect("provider ok"),
        );
        assert_eq!(events.len(), 3);
        assert_fork(&events[0], side[0].hash_slow(), blocks[0].hash_slow(), 11);
        assert_reorg(
            &events[1],
            root.hash_slow(),
            &[
                blocks[0].hash_slow(),
                blocks[1].hash_slow(),
                blocks[2].hash_slow(),
            ],
            &[
                side[0].hash_slow(),
                side[1].hash_slow(),
                side[2].hash_slow(),
                side[3].hash_slow(),
            ],
        );
        assert_new(&events[2], head.hash_slow(), 15);
    }

    #[tokio::test]
    async fn pruned_side_chain_refetches_the_dropped_child() {
        let genesis = tagged(0, B256::ZERO, 0);
        let mut arena = ForkArena::new(genesis.clone(), 4);
        let canonical = line(&genesis, &[1, 2, 3, 4, 5, 6]);
        store(&mut arena, &canonical);
        let side = line(&canonical[2], &[30, 31, 32]);
        store(&mut arena, &side);
        arena.prune();

        let source = MapSource::new(side.clone());
        let events = events_of(
            connect(&mut arena, side[2].clone(), &source, 4)
                .await
                .expect("provider ok"),
        );
        assert_eq!(source.fetched(), vec![side[1].hash_slow()]);
        assert_eq!(events.len(), 1);
        assert_reorg(
            &events[0],
            canonical[2].hash_slow(),
            &[
                canonical[3].hash_slow(),
                canonical[4].hash_slow(),
                canonical[5].hash_slow(),
            ],
            &[
                side[0].hash_slow(),
                side[1].hash_slow(),
                side[2].hash_slow(),
            ],
        );
    }

    fn observe_then_prune(arena: &mut ForkArena<Header>, header: Header) -> Option<ChainEvent> {
        let (event, gaps) = arena.observe_head(header);
        assert!(gaps.is_empty(), "setup gap {gaps:?}");
        arena.prune();
        event
    }

    /// Lookback 1 keeps the fork at `tip - 1` after the prune that drops its parent.
    /// A later prune must keep that fork. A head on it is a reorg, and a side-chain
    /// block that is not a same-height sibling is still dropped.
    #[tokio::test]
    async fn second_prune_keeps_fork_at_lookback_floor_and_reorgs() {
        let lookback = 1usize;
        let genesis = tagged(0, B256::ZERO, 0);
        let mut arena = ForkArena::new(genesis.clone(), lookback);
        let mut parent = genesis;
        let mut canonical = Vec::new();
        for tag in 1..=3u64 {
            let block = tagged(parent.number + 1, parent.hash_slow(), tag);
            observe_then_prune(&mut arena, block.clone());
            parent = block.clone();
            canonical.push(block);
        }
        let parent_of_fork = canonical[2].clone();
        let side = tagged(4, parent_of_fork.hash_slow(), 40);
        observe_then_prune(&mut arena, side.clone());

        let rival = tagged(4, parent_of_fork.hash_slow(), 41);
        observe_then_prune(&mut arena, rival.clone());
        let tip = tagged(5, rival.hash_slow(), 42);
        observe_then_prune(&mut arena, tip.clone());
        assert!(
            arena.contains(side.hash()),
            "fork one behind the tip was dropped while its height was still in the window"
        );

        let side_child = tagged(5, side.hash_slow(), 45);
        let (event, gaps) = arena.insert(side_child.clone());
        assert!(event.is_none(), "side child became a head: {event:?}");
        assert!(gaps.is_empty(), "setup gap {gaps:?}");

        let replacement = tagged(5, rival.hash_slow(), 43);
        let switched = observe_then_prune(&mut arena, replacement.clone());
        assert!(
            matches!(switched, Some(ChainEvent::Reorg { .. })),
            "same-height head should reorg, got {switched:?}"
        );
        assert!(
            arena.contains(side.hash()),
            "second prune dropped the in-window fork"
        );
        assert!(
            !arena.contains(side_child.hash()),
            "second prune kept a side-chain block that is not a same-height sibling"
        );

        let extension = tagged(5, side.hash_slow(), 44);
        let source = MapSource::new([side.clone(), parent_of_fork.clone()]);
        let events = events_of(
            connect(&mut arena, extension.clone(), &source, lookback)
                .await
                .expect("provider ok"),
        );
        assert!(
            source.fetched().is_empty(),
            "in-window fork was refetched: {:?}",
            source.fetched()
        );
        assert_eq!(events.len(), 1);
        assert_reorg(
            &events[0],
            parent_of_fork.hash_slow(),
            &[rival.hash_slow(), replacement.hash_slow()],
            &[side.hash_slow(), extension.hash_slow()],
        );
    }
}
