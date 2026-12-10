// Copyright (c) Mysten Labs, Inc.
// SPDX-License-Identifier: Apache-2.0

use std::{collections::HashMap, sync::Arc, time::Duration};

use futures::future::join_all;
use tokio::sync::{Notify, mpsc, oneshot};

use crate::{
    authority::Authority,
    block::{Block, BlockReference, RoundNumber},
    committee::Committee,
    committee::Stake,
    config::{Design, SyncParameters},
    consensus::{CommittedSubDag, DagConsensus},
    context::{Ctx, ctx_select},
    core::{
        Core,
        block_handler::CommitHandler,
        core_thread::CoreDispatch,
        syncer::{Syncer, SyncerSignals},
    },
    crypto::CryptoVerifier,
    data::Data,
    events::{BlockId, Event, HeldVia},
    metrics::{MessageKind, Metrics},
    storage::BlockReader,
    sync::{
        coding::Decoder,
        fragments::{self, Fragment, Inserted, Reassembly},
        loss::Loss,
        network::{Connection, Network, NetworkMessage, Stamp},
        queueing::QueueingMonitor,
        synchronizer::{self, BlockDisseminator, BlockFetcher, Request},
    },
};

/// The maximum number of blocks that can be requested in a single message.
pub const MAXIMUM_BLOCK_REQUEST: usize = 10;

/// The maximum number of fragments of one block that can be requested in a single message.
pub const MAXIMUM_FRAGMENT_REQUEST: usize = 1024;

/// A block its author sent within this of building it, by the author's clock, is fresh: a block
/// of the author's stream, or one pulled as early, which serves as well.
const FRESH: Duration = Duration::from_millis(100);

/// Whether `block`, sent at `sent_at` by its author, is fresh ([`FRESH`]).
fn fresh(block: &crate::block::Block, sent_at: Stamp) -> bool {
    sent_at.at.saturating_sub(block.timestamp()) < FRESH
}

pub struct NetworkSyncer<C: Ctx, D: DagConsensus> {
    inner: Arc<NetworkSyncerInner<C, D>>,
    main_task: C::JoinHandle<()>,
    syncer_task: oneshot::Receiver<()>,
    stop: mpsc::Receiver<()>,
}

pub struct NetworkSyncerInner<C: Ctx, D: DagConsensus> {
    authority: Authority,
    pub syncer: C::Dispatcher<D>,
    pub block_reader: BlockReader,
    pub notify: Arc<Notify>,
    pub(crate) committee: Arc<Committee>,
    pub(crate) quorum_threshold: Stake,
    crypto: CryptoVerifier,
    round_timeout: Duration,
    /// The least time between the replica's blocks at the frontier; zero for no pacing.
    pace: Duration,
    pub(crate) sync: SyncParameters,
    /// The shape of the DAG, which `Block::verify` checks.
    pub(crate) design: Design,
    /// With adaptive pull, the queueing delay of the blocks that arrive, for the pull's
    /// congestion control.
    pub(crate) queueing: Option<QueueingMonitor>,
    /// The blocks held in part, whose missing fragments the pull asks for.
    pub(crate) fragments: std::sync::Mutex<Reassembly>,
    /// The blocks held whole in recent rounds, and, when the sync parameters configure coding,
    /// the coded symbols received.
    pub(crate) decoder: std::sync::Mutex<Decoder>,
    /// Whether the decoder keeps blocks and symbols ([`Self::decodes`]).
    decodes: bool,
    /// With adaptive coding, the loss estimate and the peers' reports.
    pub(crate) loss: Option<std::sync::Mutex<Loss>>,
    stop: mpsc::Sender<()>,
}

impl<C: Ctx, D: DagConsensus> NetworkSyncer<C, D> {
    #[allow(clippy::too_many_arguments)]
    pub fn start(
        network: Network,
        mut core: Core<C, D>,
        round_timeout: Duration,
        enable_synchronizer: bool,
        sync: SyncParameters,
        mut commit_handler: CommitHandler<C>,
        metrics: Arc<Metrics>,
        commit_consumer: Option<mpsc::Sender<CommittedSubDag>>,
    ) -> Self {
        let authority_index = core.authority();
        let notify = Arc::new(Notify::new());
        let committed = core.take_recovered_committed_blocks();
        commit_handler.recover_committed(committed);
        let committee = core.committee().clone();
        let committee_size = committee.len();
        let design = core.design();
        let quorum_threshold = core.quorum_threshold();
        let crypto = core.verifier();
        let wal_syncer = core.wal_syncer();
        let block_reader = core.block_reader().clone();
        let pace = core.pace();
        let mut syncer = Syncer::new(
            core,
            SyncerSignals::new(notify.clone()),
            commit_handler,
            metrics.clone(),
        );
        let startup_commits = syncer.force_new_block(0);
        let syncer = C::create_dispatcher(syncer, commit_consumer.clone());
        let (stop_sender, stop_receiver) = mpsc::channel(1);
        // Occupy the only available permit, so that all
        // other calls to send() will block.
        stop_sender.try_send(()).unwrap();
        let sync_pull = sync.pull.is_some();
        let inner = Arc::new(NetworkSyncerInner {
            authority: authority_index,
            notify,
            syncer,
            block_reader,
            committee,
            quorum_threshold,
            crypto,
            round_timeout,
            pace,
            design,
            queueing: sync
                .pull
                .as_ref()
                .and_then(|pull| pull.adaptive.as_ref())
                .map(|adaptive| {
                    QueueingMonitor::new(
                        committee_size,
                        Duration::from_millis(adaptive.base_window_ms),
                    )
                }),
            loss: sync.coding.as_ref().and_then(|coding| {
                let adaptive = coding.adaptive.clone()?;
                Some(std::sync::Mutex::new(Loss::new(
                    committee_size,
                    adaptive,
                    coding.margin as f64,
                )))
            }),
            sync,
            fragments: Default::default(),
            decoder: std::sync::Mutex::new(Decoder::new(committee_size)),
            decodes: enable_synchronizer && sync_pull,
            stop: stop_sender.clone(),
        });
        let block_fetcher = Arc::new(BlockFetcher::start(
            authority_index,
            inner.clone(),
            metrics.clone(),
            enable_synchronizer,
        ));
        let main_task = C::spawn(Self::run(
            network,
            inner.clone(),
            block_fetcher,
            metrics.clone(),
            startup_commits,
            commit_consumer,
        ));
        let syncer_task = C::start_wal_syncer(wal_syncer, stop_sender);
        Self {
            inner,
            main_task,
            stop: stop_receiver,
            syncer_task,
        }
    }

    pub async fn shutdown(self) -> Syncer<C, D> {
        drop(self.stop);
        // todo - wait for network shutdown as well
        self.main_task.await.ok();
        self.syncer_task.await.ok();
        let Ok(inner) = Arc::try_unwrap(self.inner) else {
            panic!("Shutdown failed - not all resources are freed after main task is completed");
        };
        inner.syncer.stop()
    }

    async fn run(
        mut network: Network,
        inner: Arc<NetworkSyncerInner<C, D>>,
        block_fetcher: Arc<BlockFetcher<C>>,
        metrics: Arc<Metrics>,
        startup_commits: Vec<CommittedSubDag>,
        commit_consumer: Option<mpsc::Sender<CommittedSubDag>>,
    ) {
        // The startup proposal runs on the raw syncer before the dispatcher exists, so its
        // recovery-time commits are forwarded here instead. The consumer channel closes only
        // once both this sender clone and the dispatcher's are dropped (after shutdown).
        if let Some(consumer) = &commit_consumer {
            for subdag in startup_commits {
                if consumer.send(subdag).await.is_err() {
                    break;
                }
            }
        }

        let mut connections: HashMap<usize, C::JoinHandle<Option<()>>> = HashMap::new();
        let round_timeout_task = C::spawn(Self::round_timeout_task(inner.clone()));
        let cleanup_task = C::spawn(Self::cleanup_task(inner.clone()));
        while let Some(connection) = inner.recv_or_stopped(network.connection_receiver()).await {
            let peer_id = connection.peer_id;
            if let Some(task) = connections.remove(&peer_id) {
                task.await.ok();
            }

            let sender = connection.sender.clone();
            let authority = Authority::from(peer_id);
            block_fetcher.register_authority(authority, sender).await;

            let task = C::spawn(Self::connection_task(
                connection,
                inner.clone(),
                block_fetcher.clone(),
                metrics.clone(),
            ));
            connections.insert(peer_id, task);
        }
        join_all(
            connections
                .into_values()
                .chain([round_timeout_task, cleanup_task]),
        )
        .await;
        Arc::try_unwrap(block_fetcher)
            .unwrap_or_else(|_| panic!("Failed to drop all connections"))
            .shutdown()
            .await;
    }

    #[tracing::instrument(
        skip_all,
        fields(peer = %Authority::from(connection.peer_id))
    )]
    async fn connection_task(
        mut connection: Connection,
        inner: Arc<NetworkSyncerInner<C, D>>,
        block_fetcher: Arc<BlockFetcher<C>>,
        metrics: Arc<Metrics>,
    ) -> Option<()> {
        let last_seen = inner
            .block_reader
            .last_seen_by_authority(Authority::from(connection.peer_id));
        let subscribe = NetworkMessage::SubscribeOwnFrom(last_seen);
        synchronizer::send(
            &connection.sender,
            &metrics,
            MessageKind::Subscribe,
            subscribe,
        )
        .await?;

        let mut disseminator = BlockDisseminator::new(
            connection.sender.clone(),
            inner.clone(),
            Default::default(),
            metrics.clone(),
        );

        let peer = Authority::from(connection.peer_id);
        inner.syncer.authority_connection(peer, true).await;

        let resubscribe = inner.sync.resubscribe_ms.map(Duration::from_millis);
        // Under the K-partial designs a peer streams a subscriber far behind its recent blocks
        // first; the history it skipped, above `last_seen` and below the first of its blocks
        // that arrives, is asked for once this replica has built at that round.
        let kpartial = !inner.design.is_stock() && inner.sync.stream_backlog;
        let mut first_from_peer: Option<RoundNumber> = None;
        let mut history_asked = !kpartial;
        // When a fresh block of the peer's own last arrived from it, or the last subscribe was
        // sent. Other messages do not count: a peer that lost the subscribe still sends requests
        // and answers pulls.
        let mut heard = C::timestamp_utc();
        loop {
            if !history_asked && let Some(first) = first_from_peer {
                if first <= last_seen + 1 {
                    history_asked = true;
                } else if inner
                    .block_reader
                    .last_own_block_ref()
                    .is_some_and(|own| own.round >= first)
                {
                    let request = NetworkMessage::RequestOwnRange(last_seen, first - 1);
                    if let Ok(permit) = connection.sender.try_reserve() {
                        metrics.observe_message_sent(MessageKind::Subscribe, &request);
                        permit.send(request);
                        history_asked = true;
                    }
                }
            }
            let message = match resubscribe {
                None => inner.recv_or_stopped(&mut connection.receiver).await,
                // No fresh block of the peer's own for a while: the subscription may have been lost.
                Some(quiet) => ctx_select! { C;
                    message = inner.recv_or_stopped(&mut connection.receiver) => message,
                    _ = C::sleep((heard + quiet).saturating_sub(C::timestamp_utc())) => {
                        heard = C::timestamp_utc();
                        let last_seen = inner.block_reader.last_seen_by_authority(peer);
                        let subscribe = NetworkMessage::SubscribeOwnFrom(last_seen);
                        // Never wait here: a full link is not quiet, and waiting would stop
                        // the reading.
                        if let Ok(permit) = connection.sender.try_reserve() {
                            metrics.observe_message_sent(MessageKind::Subscribe, &subscribe);
                            permit.send(subscribe);
                        } else if connection.sender.is_closed() {
                            return None;
                        }
                        continue;
                    }
                },
            };
            let Some(message) = message else {
                break;
            };
            match message {
                NetworkMessage::SubscribeOwnFrom(round) => {
                    disseminator.disseminate_own_blocks(round).await
                }
                NetworkMessage::RequestOwnRange(from, until) => {
                    disseminator.stream_history(from, until).await
                }
                NetworkMessage::Block(block, sent_at) => {
                    tracing::debug!("Received {} from {}", block.reference(), peer);
                    let previous = block
                        .includes()
                        .iter()
                        .filter(|r| r.authority == block.author() && r.round < block.round())
                        .max_by_key(|r| r.round)
                        .copied();
                    let count = fragments::count(block.serialized_bytes().len());
                    inner.heard(
                        peer,
                        sent_at,
                        Some((*block.reference(), count, count, previous)),
                    );
                    if block.author() == peer {
                        if fresh(&block, sent_at) {
                            heard = C::timestamp_utc();
                        }
                        if first_from_peer.is_none() {
                            first_from_peer = Some(block.round());
                        }
                    }
                    if let Some(queueing) = &inner.queueing {
                        queueing.observe(peer, C::timestamp_utc(), sent_at.at);
                    }
                    if let Err(e) = inner.verify(&block) {
                        tracing::warn!(
                            "Rejected incorrect block {} from {}: {:?}",
                            block.reference(),
                            peer,
                            e
                        );
                        // Terminate connection upon receiving incorrect block.
                        break;
                    }
                    inner.fragments().remove(block.reference());
                    if !inner.block_reader.block_exists(*block.reference())
                        && !inner.decoder().holds(block.reference())
                    {
                        inner.record_held(&block, HeldVia::Block, peer, &metrics);
                    }
                    if inner.decodes() {
                        inner.decoder().note_whole(&block);
                    }
                    inner.syncer.add_blocks(vec![block]).await;
                    // A block held now may let symbols that cover it decode others.
                    inner.decode_and_take(&metrics).await;
                }
                NetworkMessage::Fragments(fragments, sent_at) => {
                    let push = fragments
                        .first()
                        .map(|f| (f.reference, f.count, fragments.len() as u16, None));
                    inner.heard(peer, sent_at, push);
                    if let Some(queueing) = &inner.queueing
                        && fragments
                            .first()
                            .is_some_and(|f| f.reference.authority == peer)
                    {
                        queueing.observe(peer, C::timestamp_utc(), sent_at.at);
                    }
                    let fragments = fragments.into_iter().map(|f| (f, peer)).collect();
                    let complete = inner.take_fragments(fragments, false, &metrics).await;
                    if complete
                        .iter()
                        .any(|block| block.author() == peer && fresh(block, sent_at))
                    {
                        heard = C::timestamp_utc();
                    }
                }
                NetworkMessage::Symbols(symbols, sent_at) => {
                    inner.heard(peer, sent_at, None);
                    if inner.sync.coding.is_none() || !inner.decodes() {
                        continue;
                    }
                    {
                        let mut decoder = inner.decoder();
                        for symbol in symbols {
                            if !decoder.add(symbol, peer) {
                                tracing::warn!("Rejected a malformed symbol from {peer}");
                            }
                        }
                    }
                    inner.decode_and_take(&metrics).await;
                }
                // A request that names too much ends the connection.
                NetworkMessage::RequestFragments(reference, indices) => {
                    let request = Request::Fragments(reference, indices);
                    if disseminator.request_blocks(peer, request).is_none() {
                        break;
                    }
                }
                NetworkMessage::RequestBlocks(references) => {
                    let request = Request::Blocks(references);
                    if disseminator.request_blocks(peer, request).is_none() {
                        break;
                    }
                }
                NetworkMessage::RequestWindow(root, slots) => {
                    let request = Request::Window(root, slots);
                    if disseminator.request_blocks(peer, request).is_none() {
                        break;
                    }
                }
                NetworkMessage::RequestVotes(claimed) => {
                    let request = Request::Votes(claimed);
                    if disseminator.request_blocks(peer, request).is_none() {
                        break;
                    }
                }
                NetworkMessage::BlockNotFound(_references) => {
                    // TODO: leverage this signal to request blocks from other peers
                }
            }
        }
        inner.syncer.authority_connection(peer, false).await;
        disseminator.shutdown().await;
        block_fetcher.remove_authority(peer).await;
        None
    }

    #[tracing::instrument(level = "debug", skip_all)]
    async fn round_timeout_task(inner: Arc<NetworkSyncerInner<C, D>>) -> Option<()> {
        let round_timeout = inner.round_timeout;
        // Once the pace after the replica's last block has passed, try to build once more: the
        // blocks that made it ready may have come while it waited. Armed again on each new own
        // block, however it was built: this task misses the signal of a block it built itself.
        let mut paced = true;
        let mut last_round = None;
        loop {
            let notified = inner.notify.notified();
            let round = inner
                .block_reader
                .last_own_block_ref()
                .map(|b| b.round())
                .unwrap_or_default();
            if last_round != Some(round) {
                last_round = Some(round);
                paced = inner.pace.is_zero();
            }
            ctx_select! { C;
                _sleep = C::sleep(round_timeout) => {
                    tracing::debug!("Timeout {round}");
                    // todo - more then one round timeout can happen, need to fix this
                    inner.syncer.force_new_block(round).await;
                }
                _paced = C::sleep(inner.pace), if !paced => {
                    paced = true;
                    inner.syncer.try_new_block().await;
                }
                _notified = notified => {
                    // restart loop
                }
                _stopped = inner.stopped() => {
                    return None;
                }
            }
        }
    }

    async fn cleanup_task(inner: Arc<NetworkSyncerInner<C, D>>) -> Option<()> {
        let cleanup_interval = Duration::from_secs(10);
        loop {
            ctx_select! { C;
                _sleep = C::sleep(cleanup_interval) => {
                    // Keep read lock for everything else
                    inner.syncer.cleanup().await;
                }
                _stopped = inner.stopped() => {
                    return None;
                }
            }
        }
    }

    pub async fn await_completion(self) -> Result<(), C::JoinError> {
        self.main_task.await
    }
}

impl<C: Ctx, D: DagConsensus> NetworkSyncerInner<C, D> {
    pub(crate) fn fragments(&self) -> std::sync::MutexGuard<'_, Reassembly> {
        self.fragments.lock().expect("reassembly poisoned")
    }

    /// Whether the decoder keeps blocks and symbols: only with the pull running, which prunes it.
    pub(crate) fn decodes(&self) -> bool {
        self.decodes
    }

    pub(crate) fn decoder(&self) -> std::sync::MutexGuard<'_, Decoder> {
        self.decoder.lock().expect("decoder poisoned")
    }

    /// With adaptive coding, the loss estimate.
    pub(crate) fn loss(&self) -> Option<std::sync::MutexGuard<'_, Loss>> {
        self.loss
            .as_ref()
            .map(|loss| loss.lock().expect("loss poisoned"))
    }

    /// The stamp of a message sent now.
    pub(crate) fn stamp(&self) -> Stamp {
        Stamp {
            at: C::timestamp_utc(),
            report: self.loss().map(|loss| loss.report()),
        }
    }

    /// Keep `peer`'s report, and count the fragments of a push from `peer` of its own block
    /// `reference`: `received` of `count`, with its previous block when it arrived whole.
    fn heard(
        &self,
        peer: Authority,
        stamp: Stamp,
        push: Option<(BlockReference, u16, u16, Option<BlockReference>)>,
    ) {
        let Some(mut loss) = self.loss() else {
            return;
        };
        if let Some(report) = stamp.report {
            loss.hear(peer, report);
        }
        if let Some((reference, count, received, previous)) = push
            && reference.authority == peer
        {
            loss.pushed(C::timestamp_utc(), reference, count, received, previous);
        }
    }

    /// Put `fragments` (each with its sender) into the blocks held in part, and admit the blocks
    /// completed that verify; then, with coding, decode what the symbols held now determine, and
    /// take that in too. The blocks completed.
    async fn take_fragments(
        &self,
        mut fragments: Vec<(Fragment, Authority)>,
        decoded: bool,
        metrics: &Metrics,
    ) -> Vec<Data<Block>> {
        let mut taken = Vec::new();
        // Decoded fragments may complete blocks that let more be decoded: a few passes.
        for pass in 0..4 {
            let mut complete = Vec::new();
            {
                let mut reassembly = self.fragments();
                let decoder = self.decoder();
                for (fragment, from) in fragments {
                    // Fragments of a block held whole, admitted or not, are late copies.
                    if self.block_reader.block_exists(fragment.reference)
                        || decoder.holds(&fragment.reference)
                    {
                        continue;
                    }
                    let reference = fragment.reference;
                    match reassembly.insert(fragment, from) {
                        Inserted::Complete(block) => complete.push((block, from)),
                        Inserted::Partial => {}
                        Inserted::Rejected => {
                            tracing::warn!("Rejected the fragments of {reference}")
                        }
                    }
                }
            }
            // A block put together from fragments of several senders, or decoded: an incorrect
            // one is dropped, without blaming a sender.
            complete.retain(|(block, _)| {
                let verified = self.verify(block);
                if let Err(e) = &verified {
                    tracing::warn!("Rejected reassembled block {}: {e:?}", block.reference());
                }
                verified.is_ok()
            });
            {
                let mut decoder = self.decoder();
                for (block, from) in &complete {
                    let via = if decoded || pass > 0 {
                        HeldVia::Decoded
                    } else {
                        HeldVia::Fragments
                    };
                    self.record_held(block, via, *from, metrics);
                    if self.decodes() {
                        decoder.note_whole(block);
                    }
                }
            }
            let complete: Vec<_> = complete.into_iter().map(|(block, _)| block).collect();
            if !complete.is_empty() {
                self.syncer.add_blocks(complete.clone()).await;
                taken.extend(complete);
            }
            fragments = self.decode(metrics);
            if fragments.is_empty() {
                break;
            }
        }
        taken
    }

    /// Check `block` against the committee and the shape of the DAG.
    fn verify(&self, block: &Block) -> eyre::Result<()> {
        block.verify(
            &self.committee,
            self.quorum_threshold,
            &self.crypto,
            self.design,
        )
    }

    /// Take in the fragments the symbols held determine, with coding.
    async fn decode_and_take(&self, metrics: &Metrics) {
        let decoded = self.decode(metrics);
        if !decoded.is_empty() {
            self.take_fragments(decoded, true, metrics).await;
        }
    }

    /// Record that `block` is held whole, from `from` by `via`.
    fn record_held(&self, block: &Data<Block>, via: HeldVia, from: Authority, metrics: &Metrics) {
        metrics.record_event(|| Event::Held {
            node: self.authority,
            block: BlockId::from(block.reference()),
            via,
            from,
            time_ns: C::timestamp_utc().as_nanos() as u64,
        });
    }

    /// The fragments the symbols held determine, with coding.
    fn decode(&self, metrics: &Metrics) -> Vec<(Fragment, Authority)> {
        if self.sync.coding.is_none() {
            return Vec::new();
        }
        let reassembly = self.fragments();
        let mut decoder = self.decoder();
        if decoder.is_empty() {
            return Vec::new();
        }
        // A block not held at all is sought once the replica has built a round above it.
        let overdue = self
            .block_reader
            .last_own_block_ref()
            .map_or(0, |reference| reference.round);
        let decoded = decoder.solve(
            &reassembly,
            |(author, round)| {
                self.block_reader
                    .get_blocks_at_authority_round(author, round)
            },
            overdue,
        );
        metrics.inc_decoded_fragments(decoded.len() as u64);
        decoded
    }

    // Returns None either if channel is closed or NetworkSyncerInner receives stop signal
    async fn recv_or_stopped<T>(&self, channel: &mut mpsc::Receiver<T>) -> Option<T> {
        ctx_select! { C;
            stopped = self.stop.send(()) => {
                assert!(stopped.is_err());
                None
            }
            data = channel.recv() => {
                data
            }
        }
    }

    async fn stopped(&self) {
        let stopped = self.stop.send(()).await;
        assert!(stopped.is_err());
    }
}
