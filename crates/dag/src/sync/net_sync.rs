// Copyright (c) Mysten Labs, Inc.
// SPDX-License-Identifier: Apache-2.0

use std::{collections::HashMap, sync::Arc, time::Duration};

use futures::future::join_all;
use tokio::sync::{Notify, mpsc, oneshot};

use crate::{
    authority::Authority,
    block::RoundNumber,
    committee::Committee,
    committee::Stake,
    config::{AdaptivePull, Design, SyncParameters},
    consensus::{CommittedSubDag, DagConsensus},
    context::{Ctx, ctx_select},
    core::{
        Core,
        block_handler::CommitHandler,
        core_thread::CoreDispatch,
        syncer::{Syncer, SyncerSignals},
    },
    crypto::CryptoVerifier,
    metrics::{MessageKind, Metrics},
    storage::BlockReader,
    sync::{
        fragments::{Inserted, Reassembly},
        network::{Connection, Network, NetworkMessage},
        queueing::QueueingMonitor,
        synchronizer::{BlockDisseminator, BlockFetcher, Request, SynchronizerParameters},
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
fn fresh(block: &crate::block::Block, sent_at: Duration) -> bool {
    sent_at.saturating_sub(block.timestamp()) < FRESH
}

pub struct NetworkSyncer<C: Ctx, D: DagConsensus> {
    inner: Arc<NetworkSyncerInner<C, D>>,
    main_task: C::JoinHandle<()>,
    syncer_task: oneshot::Receiver<()>,
    stop: mpsc::Receiver<()>,
}

pub struct NetworkSyncerInner<C: Ctx, D: DagConsensus> {
    pub syncer: C::Dispatcher<D>,
    pub block_reader: BlockReader,
    pub notify: Arc<Notify>,
    committee: Arc<Committee>,
    quorum_threshold: Stake,
    crypto: CryptoVerifier,
    round_timeout: Duration,
    pub(crate) sync: SyncParameters,
    /// The shape of the DAG, which `Block::verify` checks.
    pub(crate) design: Design,
    /// The queueing delay of the blocks that arrive, for the pull's congestion control.
    pub(crate) queueing: QueueingMonitor,
    /// The blocks held in part, whose missing fragments the pull asks for.
    pub(crate) fragments: std::sync::Mutex<Reassembly>,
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
        let inner = Arc::new(NetworkSyncerInner {
            notify,
            syncer,
            block_reader,
            committee,
            quorum_threshold,
            crypto,
            round_timeout,
            design,
            queueing: QueueingMonitor::new(
                committee_size,
                Duration::from_millis(
                    sync.pull
                        .as_ref()
                        .and_then(|pull| pull.adaptive.as_ref())
                        .map_or(AdaptivePull::default().base_window_ms, |a| a.base_window_ms),
                ),
            ),
            sync,
            fragments: Default::default(),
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
        metrics.observe_message_sent(MessageKind::Subscribe, &subscribe);
        connection.sender.send(subscribe).await.ok()?;

        let mut disseminator = BlockDisseminator::new(
            connection.sender.clone(),
            inner.clone(),
            SynchronizerParameters {
                stream_backlog: inner.sync.stream_backlog,
                ..Default::default()
            },
            metrics.clone(),
        );

        let id = Authority::from(connection.peer_id);
        inner.syncer.authority_connection(id, true).await;

        let peer = id;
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
                    if block.author() == peer {
                        if fresh(&block, sent_at) {
                            heard = C::timestamp_utc();
                        }
                        if first_from_peer.is_none() {
                            first_from_peer = Some(block.round());
                        }
                    }
                    if inner
                        .sync
                        .pull
                        .as_ref()
                        .is_some_and(|p| p.adaptive.is_some())
                    {
                        inner.queueing.observe(peer, C::timestamp_utc(), sent_at);
                    }
                    if let Err(e) = block.verify(
                        &inner.committee,
                        inner.quorum_threshold,
                        &inner.crypto,
                        inner.design,
                    ) {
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
                    inner.syncer.add_blocks(vec![block]).await;
                }
                NetworkMessage::Fragments(fragments, sent_at) => {
                    if fragments
                        .first()
                        .is_some_and(|f| f.reference.authority == peer)
                        && inner
                            .sync
                            .pull
                            .as_ref()
                            .is_some_and(|p| p.adaptive.is_some())
                    {
                        inner.queueing.observe(peer, C::timestamp_utc(), sent_at);
                    }
                    let mut complete = Vec::new();
                    {
                        let mut reassembly = inner.fragments();
                        for fragment in fragments {
                            if inner.block_reader.block_exists(fragment.reference) {
                                continue;
                            }
                            let reference = fragment.reference;
                            match reassembly.insert(fragment, peer) {
                                Inserted::Complete(block) => complete.push(block),
                                Inserted::Partial => {}
                                Inserted::Rejected => {
                                    tracing::warn!("Rejected the fragments of {reference}")
                                }
                            }
                        }
                    }
                    // A block put together from fragments of several senders: an incorrect one
                    // is dropped, without blaming the last sender.
                    complete.retain(|block| {
                        let verified = block.verify(
                            &inner.committee,
                            inner.quorum_threshold,
                            &inner.crypto,
                            inner.design,
                        );
                        if let Err(e) = &verified {
                            tracing::warn!(
                                "Rejected reassembled block {}: {e:?}",
                                block.reference()
                            );
                        }
                        verified.is_ok()
                    });
                    if complete
                        .iter()
                        .any(|block| block.author() == peer && fresh(block, sent_at))
                    {
                        heard = C::timestamp_utc();
                    }
                    if !complete.is_empty() {
                        inner.syncer.add_blocks(complete).await;
                    }
                }
                NetworkMessage::RequestFragments(reference, indices) => {
                    if indices.len() > MAXIMUM_FRAGMENT_REQUEST {
                        break;
                    }
                    if disseminator
                        .request_blocks(peer, Request::Fragments(reference, indices))
                        .is_none()
                    {
                        break;
                    }
                }
                NetworkMessage::RequestBlocks(references) => {
                    if references.len() > MAXIMUM_BLOCK_REQUEST {
                        // Terminate connection on receiving invalid message.
                        break;
                    }
                    let authority = Authority::from(connection.peer_id);
                    if disseminator
                        .request_blocks(authority, Request::Blocks(references))
                        .is_none()
                    {
                        break;
                    }
                }
                NetworkMessage::RequestWindow(root, slots) => {
                    if slots.len() > MAXIMUM_BLOCK_REQUEST {
                        break;
                    }
                    if disseminator
                        .request_blocks(peer, Request::Window(root, slots))
                        .is_none()
                    {
                        break;
                    }
                }
                NetworkMessage::RequestVotes(claimed) => {
                    if claimed.len() > MAXIMUM_BLOCK_REQUEST {
                        break;
                    }
                    let authority = Authority::from(connection.peer_id);
                    if disseminator
                        .request_blocks(authority, Request::Votes(claimed))
                        .is_none()
                    {
                        break;
                    }
                }
                NetworkMessage::BlockNotFound(_references) => {
                    // TODO: leverage this signal to request blocks from other peers
                }
            }
        }
        inner.syncer.authority_connection(id, false).await;
        disseminator.shutdown().await;
        block_fetcher.remove_authority(id).await;
        None
    }

    #[tracing::instrument(level = "debug", skip_all)]
    async fn round_timeout_task(inner: Arc<NetworkSyncerInner<C, D>>) -> Option<()> {
        let round_timeout = inner.round_timeout;
        loop {
            let notified = inner.notify.notified();
            let round = inner
                .block_reader
                .last_own_block_ref()
                .map(|b| b.round())
                .unwrap_or_default();
            ctx_select! { C;
                _sleep = C::sleep(round_timeout) => {
                    tracing::debug!("Timeout {round}");
                    // todo - more then one round timeout can happen, need to fix this
                    inner.syncer.force_new_block(round).await;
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
