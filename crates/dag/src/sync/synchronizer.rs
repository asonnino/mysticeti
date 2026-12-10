// Copyright (c) Mysten Labs, Inc.
// SPDX-License-Identifier: Apache-2.0

use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet},
    sync::Arc,
    time::Duration,
};

use futures::future::join_all;
use rustc_hash::FxHashMap;
use tokio::sync::mpsc;

use crate::{
    authority::Authority,
    block::{Block, BlockReference, RoundNumber},
    config::Design,
    consensus::DagConsensus,
    context::{Ctx, ctx_select},
    core::core_thread::CoreDispatch,
    data::Data,
    metrics::{MessageKind, Metrics, SyncRequestFulfilled},
    sync::{
        coding, fragments,
        net_sync::{self, NetworkSyncerInner},
        network::NetworkMessage,
        pull_control::PullControl,
    },
};

pub struct SynchronizerParameters {
    pub maximum_helpers_per_authority: usize,
    pub batch_size: usize,
    pub sample_precision: Duration,
    pub grace_period: Duration,
    pub stream_interval: Duration,
    /// See [`crate::config::SyncParameters::stream_backlog`].
    pub stream_backlog: bool,
}

impl Default for SynchronizerParameters {
    fn default() -> Self {
        Self {
            maximum_helpers_per_authority: 2,
            batch_size: 10,
            sample_precision: Duration::from_secs(5),
            grace_period: Duration::from_secs(15),
            stream_interval: Duration::from_secs(1),
            stream_backlog: false,
        }
    }
}

pub struct BlockDisseminator<C: Ctx, D: DagConsensus> {
    sender: mpsc::Sender<NetworkMessage>,
    inner: Arc<NetworkSyncerInner<C, D>>,
    own_blocks: Option<C::JoinHandle<Option<()>>>,
    /// Under the K-partial designs, the stream of the subscriber's older backlog, sent beside
    /// the recent blocks (see [`Self::disseminate_own_blocks`]).
    own_history: Option<C::JoinHandle<Option<()>>>,
    other_blocks: Vec<C::JoinHandle<Option<()>>>,
    /// The queue of the peer's requests, and the task that answers them.
    responder: Option<Responder<C>>,
    parameters: SynchronizerParameters,
    metrics: Arc<Metrics>,
}

/// The queue of a peer's requests, and the task that answers them.
type Responder<C> = (mpsc::Sender<Request>, <C as Ctx>::JoinHandle<Option<()>>);

/// A peer's request: for blocks, or for the votes for claimed blocks.
#[derive(Debug)]
pub enum Request {
    Blocks(Vec<BlockReference>),
    Votes(Vec<BlockReference>),
    /// The fragments of one block, by index.
    Fragments(BlockReference, Vec<u16>),
    /// The blocks at slots of a block's window.
    Window(BlockReference, Vec<(Authority, RoundNumber)>),
}

/// Most requests from one peer queued for an answer; a request beyond them is dropped, and the
/// peer asks again.
const QUEUED_REQUESTS: usize = 16;

impl<C: Ctx, D: DagConsensus + Send + 'static> BlockDisseminator<C, D> {
    pub fn new(
        sender: mpsc::Sender<NetworkMessage>,
        inner: Arc<NetworkSyncerInner<C, D>>,
        parameters: SynchronizerParameters,
        metrics: Arc<Metrics>,
    ) -> Self {
        Self {
            sender,
            inner,
            own_blocks: None,
            own_history: None,
            other_blocks: Vec::new(),
            responder: None,
            parameters,
            metrics,
        }
    }

    pub async fn shutdown(mut self) {
        let mut waiters = Vec::with_capacity(1 + self.other_blocks.len());
        if let Some(handle) = self.own_blocks.take() {
            C::abort(&handle);
            waiters.push(handle);
        }
        if let Some(handle) = self.own_history.take() {
            C::abort(&handle);
            waiters.push(handle);
        }
        for handle in self.other_blocks {
            C::abort(&handle);
            waiters.push(handle);
        }
        if let Some((_, handle)) = self.responder.take() {
            C::abort(&handle);
            waiters.push(handle);
        }
        join_all(waiters).await;
    }

    /// Queue a request from `peer` for an answer by the responder task, without waiting: the
    /// connection keeps reading while the answers wait for room on the link. Two replicas that
    /// each waited to answer the other, with both links full, would stop reading for good.
    /// `None` once the responder has stopped.
    pub fn request_blocks(&mut self, peer: Authority, request: Request) -> Option<()> {
        let (requests, _) = self.responder.get_or_insert_with(|| {
            let (sender, receiver) = mpsc::channel(QUEUED_REQUESTS);
            let handle = C::spawn(Self::respond(
                self.sender.clone(),
                self.inner.clone(),
                self.metrics.clone(),
                peer,
                receiver,
            ));
            (sender, handle)
        });
        match requests.try_send(request) {
            Ok(()) | Err(mpsc::error::TrySendError::Full(_)) => Some(()),
            Err(mpsc::error::TrySendError::Closed(_)) => None,
        }
    }

    /// Answer `peer`'s requests in order: each block held, then the references not held.
    async fn respond(
        sender: mpsc::Sender<NetworkMessage>,
        inner: Arc<NetworkSyncerInner<C, D>>,
        metrics: Arc<Metrics>,
        peer: Authority,
        mut requests: mpsc::Receiver<Request>,
    ) -> Option<()> {
        while let Some(request) = requests.recv().await {
            let references = match request {
                Request::Blocks(references) => references,
                // Every block held at each slot: of twins, the requester keeps those it needs.
                Request::Window(_root, slots) => slots
                    .into_iter()
                    .flat_map(|(author, round)| {
                        inner
                            .block_reader
                            .get_blocks_at_authority_round(author, round)
                    })
                    .map(|block| *block.reference())
                    .collect(),
                Request::Votes(claimed) => {
                    for claimed in claimed {
                        for vote in inner.block_reader.get_blocks_by_round(claimed.round + 1) {
                            if vote.includes().contains(&claimed) {
                                let message = NetworkMessage::Block(vote, inner.stamp());
                                metrics.observe_message_sent(MessageKind::Response, &message);
                                sender.send(message).await.ok()?
                            }
                        }
                    }
                    continue;
                }
                Request::Fragments(reference, indices) => {
                    let block = match inner.block_reader.get_block(reference) {
                        Some(block) => Some(block),
                        None if !inner.design.is_stock() => inner
                            .syncer
                            .held_blocks(vec![reference])
                            .await
                            .into_iter()
                            .next(),
                        None => None,
                    };
                    let message = match block {
                        Some(block) => {
                            let fragments = fragments::split(&block, |i| indices.contains(&i));
                            NetworkMessage::Fragments(fragments, inner.stamp())
                        }
                        None => NetworkMessage::BlockNotFound(vec![reference]),
                    };
                    let kind = match message {
                        NetworkMessage::Fragments(..) => MessageKind::Response,
                        _ => MessageKind::NotFound,
                    };
                    metrics.observe_message_sent(kind, &message);
                    sender.send(message).await.ok()?;
                    continue;
                }
            };
            let mut missing = Vec::new();
            for reference in references {
                let stored_block = inner.block_reader.get_block(reference);
                let found = stored_block.is_some();
                match stored_block {
                    Some(block) => {
                        let message = NetworkMessage::Block(block, inner.stamp());
                        metrics.observe_message_sent(MessageKind::Response, &message);
                        sender.send(message).await.ok()?
                    }
                    None => missing.push(reference),
                }
                metrics.inc_block_sync_requests_received(peer, SyncRequestFulfilled::from(found));
            }
            // Under K-partial admission a block may be held long before it is admitted (its
            // author's chain may have a hole below): answer with those too.
            if !inner.design.is_stock() && !missing.is_empty() {
                let held = inner.syncer.held_blocks(missing.clone()).await;
                missing.retain(|reference| !held.iter().any(|b| b.reference() == reference));
                for block in held {
                    let message = NetworkMessage::Block(block, inner.stamp());
                    metrics.observe_message_sent(MessageKind::Response, &message);
                    sender.send(message).await.ok()?
                }
            }
            let message = NetworkMessage::BlockNotFound(missing);
            metrics.observe_message_sent(MessageKind::NotFound, &message);
            sender.send(message).await.ok()?;
        }
        None
    }

    /// Stream the subscriber the replica's own blocks above `round`. Under the K-partial
    /// designs, with the backlog streamed, a subscriber far behind (one that restarted, say)
    /// needs only the last K rounds to admit current blocks: the stream starts K + 2 rounds
    /// below the replica's latest block, and the subscriber asks for the history it skipped once
    /// it has caught up (`RequestOwnRange`, [`Self::stream_history`]).
    /// A subscribe renewed while the stream runs, from at most one round below the latest own
    /// block, leaves the stream as it is: there is nothing to send again.
    pub async fn disseminate_own_blocks(&mut self, round: RoundNumber) {
        let latest = self
            .inner
            .block_reader
            .last_own_block_ref()
            .map_or(0, |r| r.round);
        if self.own_blocks.is_some() && round + 1 >= latest {
            return;
        }
        if let Some(existing) = self.own_blocks.take() {
            C::abort(&existing);
            existing.await.ok();
        }
        let mut from = round;
        if let Design::Kpartial { depth, .. } = self.inner.design
            && self.parameters.stream_backlog
        {
            from = from.max(latest.saturating_sub(depth + 2));
        }
        let handle = C::spawn(Self::stream_own_blocks(
            self.sender.clone(),
            self.inner.clone(),
            from,
            self.parameters.batch_size,
            self.parameters.stream_backlog,
            self.metrics.clone(),
        ));
        self.own_blocks = Some(handle);
    }

    /// Stream the subscriber the replica's own blocks above `from` up to `until`, beside the
    /// live stream; a later request replaces an earlier one.
    pub async fn stream_history(&mut self, from: RoundNumber, until: RoundNumber) {
        if let Some(existing) = self.own_history.take() {
            C::abort(&existing);
            existing.await.ok();
        }
        self.own_history = Some(C::spawn(Self::stream_own_range(
            self.sender.clone(),
            self.inner.clone(),
            from,
            until,
            self.parameters.batch_size,
            self.metrics.clone(),
        )));
    }

    /// Stream the replica's own blocks above `round` up to `until`, batch after batch, then stop.
    async fn stream_own_range(
        to: mpsc::Sender<NetworkMessage>,
        inner: Arc<NetworkSyncerInner<C, D>>,
        mut round: RoundNumber,
        until: RoundNumber,
        batch_size: usize,
        metrics: Arc<Metrics>,
    ) -> Option<()> {
        while round < until {
            let blocks = inner.block_reader.get_own_blocks(round, batch_size);
            if blocks.is_empty() {
                return Some(());
            }
            for block in blocks {
                if block.round() > until {
                    return Some(());
                }
                round = block.round();
                let message = NetworkMessage::Block(block, inner.stamp());
                metrics.observe_message_sent(MessageKind::Push, &message);
                to.send(message).await.ok()?;
            }
        }
        Some(())
    }

    async fn stream_own_blocks(
        to: mpsc::Sender<NetworkMessage>,
        inner: Arc<NetworkSyncerInner<C, D>>,
        mut round: RoundNumber,
        batch_size: usize,
        backlog: bool,
        metrics: Arc<Metrics>,
    ) -> Option<()> {
        loop {
            let notified = inner.notify.notified();
            let blocks = inner.block_reader.get_own_blocks(round, batch_size);
            let full = blocks.len() == batch_size;
            for block in blocks {
                round = block.round();
                let message = NetworkMessage::Block(block, inner.stamp());
                metrics.observe_message_sent(MessageKind::Push, &message);
                to.send(message).await.ok()?;
            }
            // A full batch may leave more behind it: with a backlog, read on at once.
            if !(backlog && full) {
                notified.await
            }
        }
    }

    #[allow(dead_code)]
    pub fn disseminate_others_blocks(&mut self, round: RoundNumber, author: Authority) {
        if self.other_blocks.len() >= self.parameters.maximum_helpers_per_authority {
            return;
        }

        let handle = C::spawn(Self::stream_others_blocks(
            self.sender.clone(),
            self.inner.clone(),
            round,
            author,
            self.parameters.batch_size,
            self.parameters.stream_interval,
            self.metrics.clone(),
        ));
        self.other_blocks.push(handle);
    }

    async fn stream_others_blocks(
        to: mpsc::Sender<NetworkMessage>,
        inner: Arc<NetworkSyncerInner<C, D>>,
        mut round: RoundNumber,
        author: Authority,
        batch_size: usize,
        stream_interval: Duration,
        metrics: Arc<Metrics>,
    ) -> Option<()> {
        loop {
            let blocks = inner
                .block_reader
                .get_others_blocks(round, author, batch_size);
            for block in blocks {
                round = block.round();
                let message = NetworkMessage::Block(block, inner.stamp());
                metrics.observe_message_sent(MessageKind::Relay, &message);
                to.send(message).await.ok()?;
            }
            C::sleep(stream_interval).await;
        }
    }
}

enum BlockFetcherMessage {
    RegisterAuthority(Authority, mpsc::Sender<NetworkMessage>),
    RemoveAuthority(Authority),
}

pub struct BlockFetcher<C: Ctx> {
    sender: mpsc::Sender<BlockFetcherMessage>,
    handle: C::JoinHandle<Option<()>>,
}

impl<C: Ctx> BlockFetcher<C> {
    pub fn start<D: DagConsensus + Send + 'static>(
        id: Authority,
        inner: Arc<NetworkSyncerInner<C, D>>,
        metrics: Arc<Metrics>,
        enable: bool,
    ) -> Self {
        let (sender, receiver) = mpsc::channel(100);
        let worker = BlockFetcherWorker::new(id, inner, receiver, metrics, enable);
        let handle = C::spawn(worker.run());
        Self { sender, handle }
    }

    pub async fn register_authority(
        &self,
        authority: Authority,
        sender: mpsc::Sender<NetworkMessage>,
    ) {
        self.sender
            .send(BlockFetcherMessage::RegisterAuthority(authority, sender))
            .await
            .ok();
    }

    pub async fn remove_authority(&self, authority: Authority) {
        self.sender
            .send(BlockFetcherMessage::RemoveAuthority(authority))
            .await
            .ok();
    }

    pub async fn shutdown(self) {
        C::abort(&self.handle);
        self.handle.await.ok();
    }
}

struct BlockFetcherWorker<C: Ctx, D: DagConsensus> {
    id: Authority,
    inner: Arc<NetworkSyncerInner<C, D>>,
    receiver: mpsc::Receiver<BlockFetcherMessage>,
    senders: HashMap<Authority, mpsc::Sender<NetworkMessage>>,
    parameters: SynchronizerParameters,
    metrics: Arc<Metrics>,
    missing: HashMap<BlockReference, Duration>,
    enable: bool,
    /// The blocks, and the votes for claimed blocks, the pull is after, when the sync
    /// parameters configure one.
    pulls: HashMap<Want, Pull>,
    /// The pull's congestion control, when it is adaptive.
    control: Option<PullControl>,
    /// The coded symbols sent, when the sync parameters configure coding.
    symbols: SymbolSender,
}

/// What the sender of coded symbols keeps.
#[derive(Default)]
struct SymbolSender {
    /// The batches sent on a trigger: the round, and whether on building it (else on holding
    /// whole blocks of it from `f + 1` other authors).
    triggered: BTreeSet<(RoundNumber, bool)>,
    /// When each block held whole was first seen, for the recent arrivals.
    seen: FxHashMap<BlockReference, Duration>,
    /// When symbols were last sent.
    last_sent: Duration,
    /// The wait before the next idle batch; it doubles after each.
    idle_wait: Option<Duration>,
    /// The batches sent, which vary the seeds.
    batches: u64,
    /// The place among the peers of the next symbol's receiver: symbols go to the peers in turn,
    /// each sender starting at its own place.
    next_peer: Option<usize>,
}

/// What the pull is after.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
enum Want {
    /// A block referenced but not held.
    Block(BlockReference),
    /// The votes for a claimed block, from a quorum.
    Votes(BlockReference),
    /// The block at a slot `(author, round)` of a held block's window, by its window bitmap:
    /// the held block (the root) and the slot.
    Slot(BlockReference, Authority, RoundNumber),
}

impl Want {
    /// The block wanted, or, for a slot, the root whose window names it.
    fn reference(&self) -> BlockReference {
        match self {
            Self::Block(reference) | Self::Votes(reference) | Self::Slot(reference, ..) => {
                *reference
            }
        }
    }

    /// The round of what is wanted.
    fn round(&self) -> RoundNumber {
        match self {
            Self::Slot(_, _, round) => *round,
            _ => self.reference().round,
        }
    }
}

/// One block, or the votes for one, the pull is after.
struct Pull {
    /// The requests sent for it so far.
    tries: u32,
    /// When it is next due.
    next_at: Duration,
    /// When the last request for it was sent.
    sent_at: Duration,
    /// The peer asked last, and the share of that peer's request queue the request takes.
    asked: Option<(Authority, usize)>,
}

/// The share of a peer's queue of requests one want takes: a request names up to
/// [`net_sync::MAXIMUM_BLOCK_REQUEST`] blocks or slots, but asks for the fragments of one block.
fn queue_share(partial: bool) -> usize {
    if partial {
        net_sync::MAXIMUM_BLOCK_REQUEST
    } else {
        1
    }
}

impl<C: Ctx, D: DagConsensus + Send + 'static> BlockFetcherWorker<C, D> {
    pub fn new(
        id: Authority,
        inner: Arc<NetworkSyncerInner<C, D>>,
        receiver: mpsc::Receiver<BlockFetcherMessage>,
        metrics: Arc<Metrics>,
        enable: bool,
    ) -> Self {
        let control = inner
            .sync
            .pull
            .as_ref()
            .and_then(|pull| pull.adaptive.clone())
            .map(PullControl::new);
        Self {
            id,
            inner,
            receiver,
            senders: Default::default(),
            parameters: Default::default(),
            metrics,
            missing: Default::default(),
            enable,
            pulls: Default::default(),
            control,
            symbols: Default::default(),
        }
    }

    async fn run(mut self) -> Option<()> {
        let interval = match &self.inner.sync.pull {
            Some(pull) => Duration::from_millis(pull.tick_ms.max(1)),
            None => self.parameters.sample_precision,
        };
        loop {
            ctx_select! { C;
                _ = C::sleep(interval) => {
                    if self.inner.sync.pull.is_some() {
                        self.pull_strategy().await
                    } else {
                        self.sync_strategy().await
                    }
                }
                message = self.receiver.recv() => {
                    match message {
                        Some(BlockFetcherMessage::RegisterAuthority(
                            authority, sender,
                        )) => {
                            self.senders.insert(authority, sender);
                        }
                        Some(BlockFetcherMessage::RemoveAuthority(
                            authority,
                        )) => {
                            self.senders.remove(&authority);
                        }
                        None => return None,
                    }
                }
            }
        }
    }

    /// Request each missing block from the author of a block waiting for it, which held it when
    /// it built on it, the latest such author first: at once when the replica is behind or the
    /// block lies two rounds or more below its quorum round (it is not in flight: a gap in the
    /// history of blocks already held), otherwise once the block has been missing for the pull
    /// timer, which leaves time for a push in flight to arrive; again after each retry
    /// interval, from the next such author; and no more once it is more than the pull depth
    /// below the lowest undecided leader.
    async fn pull_strategy(&mut self) {
        let Some(pull) = self.inner.sync.pull.clone().filter(|_| self.enable) else {
            return;
        };
        let now = C::timestamp_utc();
        let state = self.inner.syncer.pull_state().await;
        // The blocks held whole are kept a few rounds, for late fragments and for coding.
        let keep = self.inner.sync.coding.as_ref().map_or(8, |c| c.keep_rounds);
        self.inner
            .decoder()
            .prune_below(state.quorum_round.saturating_sub(keep));
        self.send_symbols(state.quorum_round, now);
        let wants: Vec<(Want, Vec<Authority>)> = state
            .missing
            .into_iter()
            .map(|(reference, holders)| (Want::Block(reference), holders))
            .chain(
                state
                    .unbacked
                    .into_iter()
                    .map(|(claimed, claimers)| (Want::Votes(claimed), claimers)),
            )
            .collect();
        // The gaps in the windows of held blocks, by their bitmaps: each slot from the root's
        // holders, rotated by its place in the gap, so that one gap is asked of several holders
        // at once.
        let mut wants = wants;
        for gap in state.gaps {
            for (i, (author, round)) in gap.slots.into_iter().enumerate() {
                let mut holders = gap.holders.clone();
                if !holders.is_empty() {
                    let len = holders.len();
                    holders.rotate_left(i % len);
                }
                wants.push((Want::Slot(gap.root, author, round), holders));
            }
        }
        // The blocks held in part are wanted too, from the peer that sent their fragments first:
        // a block may be referenced by no block held yet. Those the pull would no longer ask for
        // are dropped.
        let mut partial: HashSet<BlockReference> = HashSet::new();
        {
            let mut reassembly = self.inner.fragments();
            if let Some(depth) = pull.depth {
                reassembly.prune_below(state.lowest_undecided.saturating_sub(depth));
            }
            for (reference, from) in reassembly.partials() {
                partial.insert(reference);
                match wants
                    .iter_mut()
                    .find(|(want, _)| *want == Want::Block(reference))
                {
                    Some((_, holders)) => {
                        holders.retain(|holder| *holder != from);
                        holders.insert(0, from);
                    }
                    None => wants.push((Want::Block(reference), vec![from])),
                }
            }
        }
        let wanted: HashSet<Want> = wants.iter().map(|(want, _)| *want).collect();
        // Arrived, by the answer or otherwise; the response time of a block requested more than
        // once is ambiguous. Fed to the control in a fixed order, so that runs repeat.
        let mut arrived: Vec<(Want, Option<Duration>)> = Vec::new();
        self.pulls.retain(|want, entry| {
            let wanted = wanted.contains(want);
            if !wanted && entry.tries > 0 {
                arrived.push((
                    *want,
                    (entry.tries == 1).then(|| now.saturating_sub(entry.sent_at)),
                ));
            }
            wanted
        });
        if let Some(control) = self.control.as_mut() {
            arrived.sort_by_key(|(want, _)| *want);
            for (_, response_time) in arrived {
                control.arrived(response_time);
            }
        }

        if let Some(control) = self.control.as_mut() {
            control.tick(now, || self.inner.queueing.take_mean());
        }
        let timer = Duration::from_millis(pull.timer_ms);
        // The share of each peer's queue of requests taken by requests still in flight: a peer
        // drops a request that finds its queue full, unanswered, and the want then waits out its
        // retry, which backs off.
        let capacity = QUEUED_REQUESTS * net_sync::MAXIMUM_BLOCK_REQUEST;
        let mut queued: HashMap<Authority, usize> = HashMap::new();
        for entry in self.pulls.values() {
            if let Some((peer, share)) = entry.asked
                && entry.tries > 0
                && now < entry.next_at
            {
                *queued.entry(peer).or_default() += share;
            }
        }
        // References that may still be sent this tick: the window less those in flight.
        let mut budget = self.control.as_ref().map(|control| {
            let in_flight = self
                .pulls
                .values()
                .filter(|entry| entry.tries > 0 && now < entry.next_at)
                .count();
            control.window().saturating_sub(in_flight)
        });
        let mut requests: BTreeMap<Authority, Vec<Want>> = BTreeMap::new();
        for (want, holders) in wants {
            let reference = want.reference();
            if pull
                .depth
                .is_some_and(|depth| want.round() + depth < state.lowest_undecided)
            {
                self.pulls.remove(&want);
                continue;
            }
            // With coding, a block held in part waits for its repair deadline: symbols may
            // complete it.
            let repairing = self.inner.sync.coding.is_some()
                && matches!(want, Want::Block(reference) if partial.contains(&reference));
            let first = match &self.inner.sync.coding {
                Some(coding) if repairing => Duration::from_millis(coding.repair_ms),
                _ => timer,
            };
            let entry = self.pulls.entry(want).or_insert(Pull {
                tries: 0,
                next_at: now + first,
                sent_at: now,
                asked: None,
            });
            let old = want.round() + 2 <= state.quorum_round && !repairing;
            if (state.behind || old) && entry.tries == 0 {
                entry.next_at = entry.next_at.min(now);
            }
            if now < entry.next_at {
                continue;
            }
            if budget == Some(0) {
                continue;
            }
            // The holders known (or the block's author), each tried twice in turn; then every
            // connected peer in turn: in a sparse DAG a block may be referenced by its
            // author's next block alone, and its author may be gone or lossy, while most peers
            // hold it. From the candidate this try rotates to, the first the replica is
            // connected to: a holder that crashed would otherwise be chosen again at every try.
            // The turn over every peer starts at a peer that depends on the slot, so that the
            // wants of a replica far behind spread over the peers rather than fill one peer's
            // queue of requests, which drops what does not fit.
            let mut known = holders.clone();
            if known.is_empty() {
                known.push(reference.authority);
            }
            let tries = entry.tries as usize;
            let candidates: Vec<Authority> = if tries < 2 * known.len() {
                let start = tries % known.len();
                known[start..]
                    .iter()
                    .chain(&known[..start])
                    .copied()
                    .collect()
            } else {
                let mut peers: Vec<Authority> = self.senders.keys().copied().collect();
                peers.sort();
                if !peers.is_empty() {
                    let offset = reference.authority.index() + reference.round as usize;
                    let start = (tries - 2 * known.len() + offset) % peers.len();
                    peers.rotate_left(start);
                }
                peers
            };
            let share = queue_share(partial.contains(&reference));
            let Some(peer) = candidates.into_iter().find(|peer| {
                *peer != self.id
                    && self.senders.contains_key(peer)
                    && queued.get(peer).copied().unwrap_or(0) + share <= capacity
            }) else {
                continue;
            };
            if let Some(budget) = budget.as_mut() {
                *budget -= 1;
            }
            // With adaptive coding, a first pull of a block that symbols covered is a miss:
            // they were too few to decode it.
            let slot = match want {
                Want::Block(reference) => Some((reference.authority, reference.round)),
                Want::Slot(_, author, round) => Some((author, round)),
                Want::Votes(_) => None,
            };
            if tries == 0
                && !state.behind
                && let Some(slot) = slot
                && let Some(mut loss) = self.inner.loss()
                && self.inner.decoder().covers(&slot)
            {
                loss.miss();
            }
            *queued.entry(peer).or_default() += share;
            entry.asked = Some((peer, share));
            requests.entry(peer).or_default().push(want);
        }
        // Only a request sent counts as a try: one that finds the peer's queue full is due
        // again at the next tick.
        for (peer, wants) in requests {
            let Some(sender) = self.senders.get(&peer) else {
                continue;
            };
            let (slots, wants): (Vec<Want>, Vec<Want>) = wants
                .into_iter()
                .partition(|want| matches!(want, Want::Slot(..)));
            let (blocks, votes): (Vec<Want>, Vec<Want>) = wants
                .into_iter()
                .partition(|want| matches!(want, Want::Block(_)));
            // The slots of one root's window in one request.
            let mut by_root: BTreeMap<BlockReference, Vec<Want>> = BTreeMap::new();
            for want in slots {
                by_root.entry(want.reference()).or_default().push(want);
            }
            for (root, wants) in by_root {
                for chunk in wants.chunks(net_sync::MAXIMUM_BLOCK_REQUEST) {
                    let Ok(permit) = sender.try_reserve() else {
                        break;
                    };
                    let slots = chunk
                        .iter()
                        .filter_map(|want| match want {
                            Want::Slot(_, author, round) => Some((*author, *round)),
                            _ => None,
                        })
                        .collect();
                    let message = NetworkMessage::RequestWindow(root, slots);
                    self.metrics
                        .observe_message_sent(MessageKind::Request, &message);
                    permit.send(message);
                    self.metrics.inc_block_sync_requests_sent(peer);
                    for want in chunk {
                        let entry = self.pulls.get_mut(want).expect("requested");
                        entry.tries += 1;
                        entry.sent_at = now;
                        entry.next_at = now
                            + match &self.control {
                                Some(control) => {
                                    control.retry_after(entry.tries, pull.backoff_after)
                                }
                                None => pull.retry_after(entry.tries),
                            };
                    }
                }
            }
            // A block held in part: ask for the fragments it lacks, one request per block.
            let (partial, blocks): (Vec<(Want, Vec<u16>)>, Vec<(Want, Option<Vec<u16>>)>) = {
                let reassembly = self.inner.fragments();
                let (partial, whole): (Vec<_>, Vec<_>) = blocks
                    .into_iter()
                    .map(|want| (want, reassembly.missing(&want.reference())))
                    .partition(|(_, missing)| missing.is_some());
                (
                    partial
                        .into_iter()
                        .map(|(want, missing)| (want, missing.expect("partial")))
                        .collect(),
                    whole,
                )
            };
            let blocks: Vec<Want> = blocks.into_iter().map(|(want, _)| want).collect();
            for (want, missing) in partial {
                let Ok(permit) = sender.try_reserve() else {
                    break;
                };
                let message = NetworkMessage::RequestFragments(want.reference(), missing);
                self.metrics
                    .observe_message_sent(MessageKind::Request, &message);
                permit.send(message);
                self.metrics.inc_block_sync_requests_sent(peer);
                let entry = self.pulls.get_mut(&want).expect("requested");
                entry.tries += 1;
                entry.sent_at = now;
                entry.next_at = now
                    + match &self.control {
                        Some(control) => control.retry_after(entry.tries, pull.backoff_after),
                        None => pull.retry_after(entry.tries),
                    };
            }
            let chunks = blocks
                .chunks(net_sync::MAXIMUM_BLOCK_REQUEST)
                .chain(votes.chunks(net_sync::MAXIMUM_BLOCK_REQUEST));
            for chunk in chunks {
                let Ok(permit) = sender.try_reserve() else {
                    break;
                };
                let references: Vec<BlockReference> = chunk.iter().map(Want::reference).collect();
                let (message, kind) = match chunk[0] {
                    Want::Block(_) => (
                        NetworkMessage::RequestBlocks(references),
                        MessageKind::Request,
                    ),
                    Want::Votes(_) => (
                        NetworkMessage::RequestVotes(references),
                        MessageKind::RequestVotes,
                    ),
                    Want::Slot(..) => unreachable!("slots are asked for by window"),
                };
                self.metrics.observe_message_sent(kind, &message);
                permit.send(message);
                self.metrics.inc_block_sync_requests_sent(peer);
                for want in chunk {
                    let entry = self.pulls.get_mut(want).expect("requested");
                    entry.tries += 1;
                    entry.sent_at = now;
                    entry.next_at = now
                        + match &self.control {
                            Some(control) => control.retry_after(entry.tries, pull.backoff_after),
                            None => pull.retry_after(entry.tries),
                        };
                }
            }
        }
    }

    /// Send coded symbols, with coding: over the blocks held whole of the rounds `span - 1`
    /// below each round of which `f + 1` other authors' blocks are newly held whole, and the
    /// recent arrivals; or, after an idle wait, over the quorum round and the round above.
    fn send_symbols(&mut self, quorum_round: RoundNumber, now: Duration) {
        let Some(coding) = self.inner.sync.coding.clone() else {
            return;
        };
        if let Some(mut loss) = self.inner.loss() {
            loss.quorum(quorum_round);
        }
        let lowest = quorum_round.saturating_sub(coding.keep_rounds);
        // Both lists come sorted by reference: the stored by round and then author and digest.
        let noted = self.inner.decoder().whole_between(lowest, quorum_round + 2);
        let stored: Vec<Data<Block>> = (lowest..=quorum_round + 2)
            .flat_map(|round| self.inner.block_reader.get_blocks_by_round(round))
            .collect();
        let held = merge_by_reference(noted, stored);
        for block in &held {
            self.symbols.seen.entry(*block.reference()).or_insert(now);
        }
        self.symbols
            .seen
            .retain(|reference, _| reference.round >= lowest);
        self.symbols.triggered.retain(|(round, _)| *round >= lowest);
        let committee = &self.inner.committee;
        let validity = committee.total_stake() - self.inner.quorum_threshold + 1;
        let mut by_round: BTreeMap<RoundNumber, BTreeSet<Authority>> = BTreeMap::new();
        for block in &held {
            if block.author() != self.id {
                by_round
                    .entry(block.round())
                    .or_default()
                    .insert(block.author());
            }
        }
        use crate::config::CodingTrigger;
        // The batches due: (round, on building it, highest round covered, lowest).
        let mut batches: Vec<(RoundNumber, bool, RoundNumber, RoundNumber)> = Vec::new();
        if matches!(coding.trigger, CodingTrigger::Build | CodingTrigger::Hybrid)
            && let Some(own) = self.inner.block_reader.last_own_block_ref()
            && own.round > coding.span
            && !self.symbols.triggered.contains(&(own.round, true))
        {
            batches.push((own.round, true, own.round - 1, own.round - coding.span));
        }
        if coding.trigger != CodingTrigger::Build {
            for (round, authors) in &by_round {
                let stake: u64 = authors
                    .iter()
                    .map(|a| committee.get_stake(*a).unwrap_or(0))
                    .sum();
                if *round >= coding.span
                    && stake >= validity
                    && !self.symbols.triggered.contains(&(*round, false))
                {
                    let (high, low) = match coding.trigger {
                        CodingTrigger::Held => (*round, *round + 1 - coding.span),
                        CodingTrigger::HeldBelow => (*round - 1, *round - coding.span),
                        _ => (*round, *round),
                    };
                    batches.push((*round, false, high, low));
                }
            }
        }
        if !batches.is_empty() {
            self.symbols.idle_wait = None;
            for (round, build, high, low) in batches {
                self.symbols.triggered.insert((round, build));
                self.send_batch(&coding, &held, high, low, lowest, u64::from(build), now);
            }
            return;
        }
        let wait = self
            .symbols
            .idle_wait
            .unwrap_or(Duration::from_millis(coding.idle_ms));
        if now >= self.symbols.last_sent + wait {
            let top = quorum_round + 1;
            self.send_batch(&coding, &held, top, quorum_round, lowest, 2, now);
            self.symbols.last_sent = now;
            self.symbols.idle_wait = Some((wait * 2).min(Duration::from_secs(2)));
        }
    }

    /// One batch of symbols over the blocks of `held` from `full` to `top`, and those of older
    /// rounds down to `lowest` first seen within `recent_ms`; `kind` tells apart the batches
    /// over the same rounds sent at different triggers.
    #[allow(clippy::too_many_arguments)]
    fn send_batch(
        &mut self,
        coding: &crate::config::Coding,
        held: &[Data<Block>],
        top: RoundNumber,
        full: RoundNumber,
        lowest: RoundNumber,
        kind: u64,
        now: Duration,
    ) {
        // Older blocks first seen since the last batch, less `recent_ms`: each block held is
        // covered at least once, however late it comes.
        let since = self
            .symbols
            .last_sent
            .min(now.saturating_sub(Duration::from_millis(coding.recent_ms)))
            .saturating_sub(Duration::from_millis(coding.recent_ms));
        let blocks: Vec<Data<Block>> = held
            .iter()
            .filter(|block| {
                let round = block.round();
                (full..=top).contains(&round)
                    || (round >= lowest
                        && round < full
                        && self
                            .symbols
                            .seen
                            .get(block.reference())
                            .is_some_and(|seen| *seen >= since))
            })
            .cloned()
            .collect();
        let Some(bottom) = blocks.iter().map(|block| block.round()).min() else {
            return;
        };
        let n = self.inner.committee.len();
        let (covered, slots, counts) = coding::cover(&blocks, top, bottom, n);
        let fragments = coding::fragment_count(&covered);
        let mut peers: Vec<Authority> = self
            .senders
            .keys()
            .copied()
            .filter(|peer| *peer != self.id)
            .collect();
        if peers.is_empty() {
            return;
        }
        peers.sort();
        // With adaptive coding, each receiver its share of what its report asks for; the
        // offset is the same at every sender, so the shares add up.
        let shares: Option<Vec<(Authority, u64)>> = self.inner.loss().map(|loss| {
            let offset = top * 3 + kind;
            let live = loss.live(now, self.id, n - 1);
            peers
                .iter()
                .map(|peer| {
                    let (p, m) = loss.plan_for(*peer);
                    let position = (peer.index() + n - self.id.index() - 1) % n;
                    let k =
                        crate::sync::loss::share(p, m, fragments, position, n - 1, live, offset);
                    (*peer, k)
                })
                .collect()
        });
        let count = match &shares {
            Some(shares) => shares.iter().map(|(_, k)| k).sum(),
            None => coding::poisson_q999(coding.loss * fragments as f64) + coding.margin,
        };
        if count == 0 {
            return;
        }
        let batch = self.symbols.batches;
        self.symbols.batches += 1;
        let seeds = (0..count).map(|i| {
            (self.id.index() as u64) << 48 ^ top << 20 ^ batch << 8 ^ i ^ 0x5eed_0000_0000_0000
        });
        let covered = Arc::new(covered);
        let symbols = coding::encode(
            &covered,
            &slots,
            &counts,
            top,
            seeds,
            !coding.virtual_payload,
        );
        let mut by_peer: BTreeMap<Authority, Vec<coding::Symbol>> = BTreeMap::new();
        match shares {
            Some(shares) => {
                let mut symbols = symbols.into_iter();
                for (peer, k) in shares {
                    by_peer
                        .entry(peer)
                        .or_default()
                        .extend(symbols.by_ref().take(k as usize));
                }
            }
            None => {
                let start = *self.symbols.next_peer.get_or_insert(self.id.index());
                let sent = symbols.len();
                for (i, symbol) in symbols.into_iter().enumerate() {
                    let peer = peers[(start + i) % peers.len()];
                    by_peer.entry(peer).or_default().push(symbol);
                }
                self.symbols.next_peer = Some((start + sent) % peers.len());
            }
        }
        by_peer.retain(|_, symbols| !symbols.is_empty());
        for (peer, symbols) in by_peer {
            let Some(sender) = self.senders.get(&peer) else {
                continue;
            };
            let Ok(permit) = sender.try_reserve() else {
                continue;
            };
            let message = NetworkMessage::Symbols(symbols, self.inner.stamp());
            self.metrics
                .observe_message_sent(MessageKind::Symbol, &message);
            permit.send(message);
        }
        self.symbols.last_sent = now;
    }

    async fn sync_strategy(&mut self) {
        if !self.enable {
            return;
        }

        let now = C::timestamp_utc();
        let mut to_request = Vec::new();
        let missing_blocks = self.inner.syncer.get_missing_blocks().await;
        for (authority, missing) in missing_blocks.into_iter().enumerate() {
            self.metrics
                .set_missing_blocks(Authority::from(authority), missing.len() as i64);

            for reference in missing {
                let time = self.missing.entry(reference).or_insert(now);
                if now.checked_sub(*time).unwrap_or_default() >= self.parameters.grace_period {
                    to_request.push(reference);
                    self.missing.remove(&reference);
                }
            }
        }
        self.missing.retain(|_, time| {
            now.checked_sub(*time).unwrap_or_default() < self.parameters.grace_period
        });
        C::canonical_order(&mut to_request);

        for chunks in to_request.chunks(net_sync::MAXIMUM_BLOCK_REQUEST) {
            let Some((peer, permit)) = self.sample_peer(&[self.id]) else {
                break;
            };
            let message = NetworkMessage::RequestBlocks(chunks.to_vec());
            self.metrics
                .observe_message_sent(MessageKind::Request, &message);
            permit.send(message);

            self.metrics.inc_block_sync_requests_sent(peer);
        }
    }

    fn sample_peer(
        &self,
        except: &[Authority],
    ) -> Option<(Authority, mpsc::Permit<'_, NetworkMessage>)> {
        let mut senders = self
            .senders
            .iter()
            .filter(|&(index, _)| !except.contains(index))
            .collect::<Vec<_>>();

        C::shuffle_by_key(&mut senders, |(authority, _)| **authority);

        for (peer, sender) in senders {
            if let Ok(permit) = sender.try_reserve() {
                return Some((*peer, permit));
            }
        }
        None
    }
}

/// The blocks of `a` and `b`, each sorted by reference, merged in that order without repeats.
fn merge_by_reference(a: Vec<Data<Block>>, b: Vec<Data<Block>>) -> Vec<Data<Block>> {
    let mut out: Vec<Data<Block>> = Vec::with_capacity(a.len() + b.len());
    let (mut a, mut b) = (a.into_iter().peekable(), b.into_iter().peekable());
    loop {
        let next = match (a.peek(), b.peek()) {
            (Some(x), Some(y)) if x.reference() <= y.reference() => a.next(),
            (Some(_), Some(_)) => b.next(),
            (Some(_), None) => a.next(),
            (None, _) => b.next(),
        };
        let Some(block) = next else {
            return out;
        };
        if out.last().is_none_or(|last| last.reference() != block.reference()) {
            out.push(block);
        }
    }
}
