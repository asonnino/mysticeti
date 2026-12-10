// Copyright (c) Mysten Labs, Inc.
// SPDX-License-Identifier: Apache-2.0

pub mod block_handler;
mod block_manager;
pub mod core_thread;
pub mod syncer;
pub mod threshold_clock;

use std::{
    collections::{HashSet, VecDeque},
    mem,
    sync::Arc,
    time::Duration,
};

use self::{
    block_handler::RealBlockHandler, block_manager::BlockManager,
    threshold_clock::ThresholdClockAggregator,
};
use crate::{
    authority::Authority,
    block::{Block, BlockReference, GENESIS_ROUND, RoundNumber, Shape, transaction::Transaction},
    block_store::{CommitData, OwnBlockData},
    committee::{Committee, Stake, StakeAggregator},
    config::{BuildRule, DagParameters, Design},
    consensus::{CommittedSubDag, DagConsensus, LeaderStatus},
    context::Ctx,
    crypto::{CryptoEngine, CryptoVerifier},
    data::Data,
    events::{BlockId, Event},
    metrics::Metrics,
    state::RecoveredState,
    storage::{BlockReader, Storage},
    wal::{WalPosition, WalSyncer},
};

/// Most holders [`Core::pull_state`] names for one missing block.
const PULL_HOLDERS: usize = 4;

/// The held blocks whose window gaps the pull looks at, the most recent first.
const WINDOW_ROOTS: usize = 64;

pub struct Core<C: Ctx, D: DagConsensus> {
    block_manager: BlockManager,
    pending: VecDeque<(WalPosition, MetaStatement)>,
    last_own_block: OwnBlockData,
    block_handler: RealBlockHandler<C>,
    authority: Authority,
    threshold_clock: ThresholdClockAggregator,
    pub(crate) committee: Arc<Committee>,
    last_decided: Option<(RoundNumber, Authority)>,
    storage: Storage,
    pub metrics: Arc<Metrics>,
    fsync: bool,
    crypto: CryptoEngine,
    // todo - ugly, probably need to merge syncer and core
    recovered_committed_blocks: Option<HashSet<BlockReference>>,
    committer: D,
    build: BuildRule,
    design: Design,
    /// The depth K of the window bitmap the blocks built carry; none when unset.
    bitmap_depth: Option<RoundNumber>,
    /// The least time between the replica's blocks at the frontier ([`Self::pace_wait`]).
    pace: Duration,
    /// Under the K-partial designs, the own blocks built and not yet output, by round.
    unoutput: std::collections::BTreeMap<RoundNumber, Data<Block>>,
}

/// One voting round watched for the fast commit quorum completing between two own
/// proposals; see [`Core::fast_commit_watch`].
#[derive(Debug, Clone, Copy)]
struct WatchedVotingRound {
    /// The round whose blocks are the votes for the watched, not yet decided leader slot.
    round: RoundNumber,
    /// Whether the fast commit quorum was already present when the watch was taken.
    quorum_reached: bool,
}

/// Snapshot of the fast-quorum state at the voting rounds of the first undecided leader
/// slots, taken before new blocks are added; see [`Core::fast_commit_watch`].
#[derive(Debug, Clone, Copy)]
pub struct FastCommitWatch {
    /// The fast direct-commit quorum; larger than the threshold-clock quorum.
    fast_quorum: Stake,
    /// Votes for a further leader of the last decided round: the blocks of the round after
    /// it (with several leaders per round, that slot may still be undecided).
    same_round_slot: WatchedVotingRound,
    /// Votes for the first leader of the round after the last decided one: the blocks two
    /// rounds after it.
    next_round_slot: WatchedVotingRound,
}

/// What the pull needs to know of the DAG.
#[derive(Debug, Default, Clone)]
pub struct PullState {
    /// Each block referenced but not held, with the authors of the blocks waiting for it, most
    /// recent first: they held it when they built on it.
    pub missing: Vec<(BlockReference, Vec<Authority>)>,
    /// Each claimed block whose votes are not held from a quorum, with the authors of the held
    /// blocks that claim it: they held the votes when they claimed it.
    pub unbacked: Vec<(BlockReference, Vec<Authority>)>,
    /// Whether the node is behind: blocks of `f + 1` other authors lie two rounds or more above
    /// its quorum round, so what it lacks is not in flight.
    pub behind: bool,
    /// The round of the lowest leader slot not yet decided.
    pub lowest_undecided: RoundNumber,
    /// The node's quorum round (its threshold clock).
    pub quorum_round: RoundNumber,
    /// The gaps in the windows of the held blocks not yet admitted, by their bitmaps, when
    /// blocks carry them.
    pub gaps: Vec<crate::core::block_manager::WindowGap>,
}

#[derive(Debug)]
pub enum MetaStatement {
    Include(BlockReference),
    Payload(Vec<Transaction>),
}

impl<C: Ctx, D: DagConsensus> Core<C, D> {
    #[allow(clippy::too_many_arguments)]
    pub fn open(
        mut block_handler: RealBlockHandler<C>,
        authority: Authority,
        committee: Arc<Committee>,
        metrics: Arc<Metrics>,
        mut storage: Storage,
        recovered: RecoveredState,
        fsync: bool,
        committer: D,
        crypto: CryptoEngine,
    ) -> Self {
        let RecoveredState {
            last_own_block,
            mut pending,
            unprocessed_blocks,
            last_committed_leader,
            committed_blocks,
        } = recovered;
        let quorum_threshold = committer.quorum_threshold();
        let mut threshold_clock = ThresholdClockAggregator::new(0, quorum_threshold);
        let last_own_block = if let Some(own_block) = last_own_block {
            let mut recovered_transactions = 0;
            for (_, statement) in pending.iter() {
                match statement {
                    MetaStatement::Include(include) => {
                        threshold_clock.add_block(*include, &committee)
                    }
                    MetaStatement::Payload(payload) => recovered_transactions += payload.len(),
                }
            }
            block_handler.recover_pending_transactions(recovered_transactions);
            own_block
        } else {
            // todo(fix) - this technically has a race condition if node crashes after genesis
            assert!(pending.is_empty());
            // Initialize empty block store
            // A lot of this code is shared with Self::add_blocks,
            // this is not great and some code reuse would be great
            let own_genesis_block = Block::genesis(authority);
            let other_genesis_blocks: Vec<_> = committee
                .authorities()
                .filter(|&a| a != authority)
                .map(Block::genesis)
                .collect();
            assert_eq!(own_genesis_block.author(), authority);
            for block in other_genesis_blocks {
                let reference = *block.reference();
                threshold_clock.add_block(reference, &committee);
                let position = storage.insert_block(block);
                pending.push_back((position, MetaStatement::Include(reference)));
            }
            threshold_clock.add_block(*own_genesis_block.reference(), &committee);
            let own_block_data = OwnBlockData {
                next_entry: WalPosition::MAX,
                block: own_genesis_block,
            };
            storage.insert_own_block(&own_block_data);
            own_block_data
        };
        let block_manager = BlockManager::new(storage.block_reader().clone(), &committee);

        let mut this = Self {
            block_manager,
            pending,
            last_own_block,
            block_handler,
            authority,
            threshold_clock,
            committee,
            last_decided: last_committed_leader
                .map(|leader_ref| (leader_ref.round(), leader_ref.authority)),
            storage,
            metrics,
            fsync,
            crypto,
            recovered_committed_blocks: Some(committed_blocks),
            committer,
            build: BuildRule::Stock,
            design: Design::Stock,
            bitmap_depth: None,
            pace: Duration::ZERO,
            unoutput: Default::default(),
        };

        if !unprocessed_blocks.is_empty() {
            tracing::info!(
                "Replaying {} blocks for transaction aggregator",
                unprocessed_blocks.len()
            );
            this.run_block_handler();
        }

        this
    }

    pub fn quorum_threshold(&self) -> Stake {
        self.committer.quorum_threshold()
    }

    pub fn verifier(&self) -> CryptoVerifier {
        self.crypto.verifier()
    }

    // Note that generally when you update this function you
    // also want to change genesis initialization above
    pub fn add_blocks(&mut self, mut blocks: Vec<Data<Block>>) -> Vec<Data<Block>> {
        let _timer = self.metrics.utilization_timer("Core::add_blocks");
        blocks.retain(|block| {
            match self.kpartial_valid(
                block.author(),
                block.round(),
                block.includes(),
                block.claims(),
            ) {
                Ok(()) => true,
                Err(reason) => {
                    tracing::warn!("Rejected {}: {reason}", block.reference());
                    false
                }
            }
        });
        let processed = self.block_manager.add_blocks(blocks, &mut self.storage);
        let mut result = Vec::with_capacity(processed.len());
        let time_ns = C::timestamp_utc().as_nanos() as u64;
        for (position, processed) in processed.into_iter() {
            self.metrics.record_event(|| Event::Admitted {
                node: self.authority,
                block: BlockId::from(processed.reference()),
                time_ns,
            });
            self.threshold_clock
                .add_block(*processed.reference(), &self.committee);
            self.pending
                .push_back((position, MetaStatement::Include(*processed.reference())));
            result.push(processed);
        }
        self.run_block_handler();
        result
    }

    fn run_block_handler(&mut self) {
        let _timer = self.metrics.utilization_timer("Core::run_block_handler");
        // Always accept transactions for now; pass `false` during shutdown
        // to stop including new transactions in proposed blocks.
        let statements = self.block_handler.handle_blocks(true);
        let serialized_statements =
            bincode::serialize(&statements).expect("Payload serialization failed");
        let position = self.storage.write_payload(&serialized_statements);
        self.pending
            .push_back((position, MetaStatement::Payload(statements)));
    }

    pub fn try_new_block(&mut self) -> Option<Data<Block>> {
        let _timer = self.metrics.utilization_timer("Core::try_new_block");
        let clock_round = self.threshold_clock.get_round();
        if clock_round <= self.last_proposed() {
            return None;
        }
        // Under the K-partial designs, build only a valid block: the threshold clock moves up
        // on one block of a higher round, which under these designs need not bring a quorum of
        // the round below with it. Wait for more blocks to be admitted instead.
        let kpartial = (!self.design.is_stock()).then(|| {
            (
                self.kpartial_includes(clock_round),
                self.kpartial_claims(clock_round),
            )
        });
        if let Some((includes, claims)) = &kpartial
            && let Err(reason) = self.kpartial_valid(self.authority, clock_round, includes, claims)
        {
            tracing::debug!("Not building round {clock_round} yet: {reason}");
            return None;
        }

        let mut includes = vec![];
        let mut statements = vec![];

        let first_include_index = self
            .pending
            .iter()
            .position(|(_, statement)| match statement {
                MetaStatement::Include(block_ref) => block_ref.round >= clock_round,
                _ => false,
            })
            .unwrap_or(self.pending.len());

        let mut taken = self.pending.split_off(first_include_index);
        // Split off returns the "tail", what we want is keep the tail in "pending" and get the head
        mem::swap(&mut taken, &mut self.pending);
        let mut claims = Vec::new();
        if self.design.is_stock() {
            // Compress the references in the block
            // Iterate through all the include statements in the block,
            // and make a set of all the references in their includes.
            let mut references_in_block: HashSet<BlockReference> = HashSet::new();
            references_in_block.extend(self.last_own_block.block.includes());
            for (_, statement) in &taken {
                if let MetaStatement::Include(block_ref) = statement {
                    // for all the includes in the block, add the references in the block to the set
                    if let Some(block) = self.storage.block_reader().get_block(*block_ref) {
                        references_in_block.extend(block.includes());
                    }
                }
            }
            includes.push(*self.last_own_block.block.reference());
            for (_, statement) in taken.into_iter() {
                match statement {
                    MetaStatement::Include(include) => {
                        if !references_in_block.contains(&include) {
                            includes.push(include);
                        }
                    }
                    MetaStatement::Payload(payload) => {
                        statements.extend(payload);
                    }
                }
            }
        } else {
            for (_, statement) in taken {
                if let MetaStatement::Payload(payload) = statement {
                    statements.extend(payload);
                }
            }
            (includes, claims) = kpartial.expect("K-partial");
        }

        assert!(!includes.is_empty());
        let window = self
            .bitmap_depth
            .map(|depth| self.window_bitmap(clock_round, depth, &includes))
            .unwrap_or_default();
        let time_ns = C::timestamp_utc().as_nanos() as u64;
        let block = Block::new(
            self.authority,
            clock_round,
            includes,
            claims,
            window,
            statements,
            time_ns,
            &self.crypto,
        );
        assert_eq!(
            block.includes().first().unwrap().authority,
            self.authority,
            "Invalid block {}",
            block
        );

        let block = Data::new(block);
        if block.serialized_bytes().len() > crate::storage::wal::MAX_ENTRY_SIZE / 2 {
            panic!(
                "Created an oversized block \
                (check all limits set properly: {} > {}): {:#?}",
                block.serialized_bytes().len(),
                crate::storage::wal::MAX_ENTRY_SIZE / 2,
                block
            );
        }
        self.metrics.record_event(|| Event::Built {
            node: self.authority,
            block: BlockId::from(block.reference()),
            includes: block.includes().iter().map(BlockId::from).collect(),
            claims: block.claims().iter().map(BlockId::from).collect(),
            bytes: block.serialized_bytes().len() as u64,
            time_ns,
        });
        self.threshold_clock
            .add_block(*block.reference(), &self.committee);
        if !self.design.is_stock() {
            self.unoutput.insert(block.round(), block.clone());
        }
        self.block_handler.handle_proposal(&block);
        self.proposed_block_stats(&block);
        let next_entry = if let Some((pos, _)) = self.pending.front() {
            *pos
        } else {
            WalPosition::MAX
        };
        self.last_own_block = OwnBlockData {
            next_entry,
            block: block.clone(),
        };
        self.storage.insert_own_block(&self.last_own_block);

        if self.fsync {
            self.storage.sync();
        }

        tracing::debug!("Created block {block:?}");
        Some(block)
    }

    pub fn wal_syncer(&self) -> WalSyncer {
        self.storage.syncer()
    }

    fn proposed_block_stats(&self, block: &Data<Block>) {
        self.metrics
            .observe_proposed_block_size_bytes(block.serialized_bytes().len());
        let transactions = block.transactions().len();
        self.metrics
            .observe_proposed_block_transaction_count(transactions);
        self.metrics.observe_proposed_block_vote_count(0);
    }

    pub fn try_commit(&mut self) -> Vec<Data<Block>> {
        let metrics = &self.metrics;
        let authority = self.authority;
        let time_ns = C::timestamp_utc().as_nanos() as u64;
        let mut latest = self.last_decided;
        let sequence: Vec<_> = self
            .committer
            .try_commit(self.last_decided)
            .inspect(|leader| {
                metrics.inc_decided_leaders(leader);
                metrics.record_event(|| {
                    Event::decided(authority, leader, time_ns)
                        .expect("the committer yields decisions")
                });
                latest = Some((leader.round(), leader.authority()));
            })
            .filter_map(LeaderStatus::into_decided_block)
            .collect();
        self.last_decided = latest;
        sequence
    }

    /// Snapshot, before new blocks are added, whether the fast commit quorum is present at
    /// the voting rounds of the first undecided leader slots. `None` unless the protocol's
    /// fast quorum exceeds the threshold-clock quorum: only then can a fast commit become
    /// possible between two own proposals, which is when the commit rule otherwise runs.
    pub fn fast_commit_watch(&self) -> Option<FastCommitWatch> {
        let fast_quorum = self.committer.fast_commit_quorum_above_clock()?;
        let last_decided_round = self
            .last_decided
            .map(|(round, _)| round)
            .unwrap_or(GENESIS_ROUND);
        let watch = |round| WatchedVotingRound {
            round,
            quorum_reached: self.stake_at_round_reaches(round, fast_quorum),
        };
        Some(FastCommitWatch {
            fast_quorum,
            same_round_slot: watch(last_decided_round + 1),
            next_round_slot: watch(last_decided_round + 2),
        })
    }

    /// Whether adding blocks since `watch` completed the fast commit quorum at one of the
    /// watched voting rounds, so that running the commit rule now may fast-commit a leader.
    pub fn fast_commit_quorum_crossed(&self, watch: &FastCommitWatch) -> bool {
        [watch.same_round_slot, watch.next_round_slot]
            .iter()
            .any(|voting_round| {
                !voting_round.quorum_reached
                    && self.stake_at_round_reaches(voting_round.round, watch.fast_quorum)
            })
    }

    /// Whether the authorities with a block at `round` hold at least `threshold` stake.
    fn stake_at_round_reaches(&self, round: RoundNumber, threshold: Stake) -> bool {
        let mut aggregator = StakeAggregator::new(threshold);
        self.block_reader()
            .get_blocks_by_round(round)
            .iter()
            .any(|block| aggregator.add(block.author(), &self.committee))
    }

    pub fn pull_state(&self) -> PullState {
        let mut missing = Vec::new();
        for reference in self.block_manager.missing_blocks().iter().flatten() {
            // The authors of the latest few blocks waiting for it (or, K-partial, on those)
            // suffice to rotate among; a rejoining replica may have thousands waiting.
            let holders = self
                .block_manager
                .holders_of(reference, self.authority, PULL_HOLDERS);
            missing.push((*reference, holders));
        }
        missing.sort_by_key(|(reference, _)| (reference.round, reference.authority));

        let clock = self.threshold_clock.get_round();
        let mut highest: Vec<RoundNumber> = self
            .committee
            .authorities()
            .map(|authority| self.block_reader().last_seen_by_authority(authority))
            .collect();
        for (slot, &round) in highest.iter_mut().zip(self.block_manager.highest_pending()) {
            *slot = (*slot).max(round);
        }
        let behind = self.others_hold(|authority| highest[authority.index()] >= clock + 2);
        let lowest_undecided = self.last_decided.map_or(0, |(round, _)| round) + 1;
        let mut unbacked: Vec<_> = self
            .block_manager
            .unbacked_claims()
            .into_iter()
            .map(|(claimed, claimers)| {
                let mut holders = Vec::new();
                add_holders(&mut holders, claimers, self.authority, PULL_HOLDERS);
                (claimed, holders)
            })
            .collect();
        unbacked.sort_by_key(|(reference, _)| (reference.round, reference.authority));
        let gaps = if self.bitmap_depth.is_some() {
            self.block_manager
                .window_gaps(WINDOW_ROOTS, self.authority, PULL_HOLDERS)
        } else {
            Vec::new()
        };
        PullState {
            missing,
            unbacked,
            behind,
            gaps,
            lowest_undecided,
            quorum_round: clock,
        }
    }

    pub fn cleanup(&mut self) {
        const RETAIN_BELOW_COMMIT_ROUNDS: RoundNumber = 100;

        let last_decided_round = self
            .last_decided
            .map(|(round, _)| round)
            .unwrap_or(GENESIS_ROUND);
        // Under the K-partial designs nothing reads below K + D rounds under the lowest
        // undecided leader: windows reach K rounds below a block, output D below a leader.
        let retain = match self.design {
            Design::Kpartial { depth, output, .. } => depth + output.unwrap_or(depth),
            Design::Stock => RETAIN_BELOW_COMMIT_ROUNDS,
        };
        let threshold = last_decided_round.saturating_sub(retain);
        self.storage.block_reader().cleanup(threshold);
        if !self.design.is_stock() {
            self.block_manager.prune_below(threshold);
        }

        self.block_handler.cleanup();
    }

    /// This only checks readiness in terms of helping liveness for commit rule,
    /// try_new_block might still return None if threshold clock is not ready
    ///
    /// The algorithm to calling is roughly:
    /// if timeout || commit_ready_new_block then try_new_block(..)
    pub fn ready_new_block(&self, connected_authorities: &HashSet<Authority>) -> bool {
        let quorum_round = self.threshold_clock.get_round();

        // Leader round check. The floor of 1 keeps `leader_round = quorum_round - 1`
        // positive at startup; the committer itself filters genesis (round 0) out of
        // its output sequence. In steady state the last decided leader's round
        // dominates the max.
        let last_decided_round = self
            .last_decided
            .map(|(round, _)| round)
            .unwrap_or(GENESIS_ROUND);
        if quorum_round <= last_decided_round.max(1) {
            return false;
        }
        let leader_round = quorum_round - 1;
        let reader = self.storage.block_reader();
        let connected = |a: &Authority| connected_authorities.contains(a);
        let leaders: Vec<Authority> = match self.committer.get_leaders(leader_round) {
            Some(leaders) => leaders.filter(connected).collect(),
            None => self.committee.authorities().filter(connected).collect(),
        };
        match self.build {
            BuildRule::Stock => {
                reader.all_blocks_exists_at_authority_round(leaders.into_iter(), leader_round)
            }
            BuildRule::Reactive => {
                // f + 1 other authors hold blocks of the quorum round: the replica is behind.
                self.others_hold(|authority| {
                    reader.block_exists_at_authority_round(authority, quorum_round)
                }) || (self.leaders_held_or_passed(&leaders, leader_round)
                    && self.votes_held(leader_round, last_decided_round))
            }
        }
    }

    /// The least time between the replica's blocks at the frontier.
    pub fn pace(&self) -> Duration {
        self.pace
    }

    /// How long the replica waits yet before it builds its block of the threshold clock's round.
    /// Only at the frontier, when it has seen no block of another author, admitted or pending, of
    /// that round or above: until [`Self::pace`] after its previous block. A replica behind the
    /// others does not wait.
    pub fn pace_wait(&self) -> Duration {
        if self.pace.is_zero() {
            return Duration::ZERO;
        }
        let round = self.threshold_clock.get_round();
        let reader = self.storage.block_reader();
        let pending = self.block_manager.highest_pending();
        let behind = self.committee.authorities().any(|a| {
            a != self.authority && reader.last_seen_by_authority(a).max(pending[a.index()]) >= round
        });
        if behind {
            return Duration::ZERO;
        }
        (self.last_own_block.block.timestamp() + self.pace).saturating_sub(C::timestamp_utc())
    }

    /// Take from `parameters` the build rule, the design with its admission rule, and the depth
    /// of the window bitmap the blocks built carry.
    pub fn configure(&mut self, parameters: &DagParameters) {
        self.build = parameters.build;
        self.design = parameters.design;
        if let Design::Kpartial { depth, .. } = self.design {
            let quorum = self.quorum_threshold();
            self.block_manager.set_kpartial(depth, quorum);
        }
        self.pace = Duration::from_millis(parameters.pace_ms.unwrap_or(0));
        self.bitmap_depth = parameters
            .sync
            .pull
            .as_ref()
            .and_then(|pull| pull.bitmap_depth(self.design));
    }

    pub fn design(&self) -> Design {
        self.design
    }

    /// The encoded bitmap of the window of a block of `round` with references `includes`: the
    /// blocks held that the references reach down to round `round - depth - 1`.
    fn window_bitmap(
        &self,
        round: RoundNumber,
        depth: RoundNumber,
        includes: &[BlockReference],
    ) -> Vec<u8> {
        let reader = self.storage.block_reader();
        let lowest = round.saturating_sub(depth + 1);
        let reached = crate::window::reach(includes, lowest, |reference| {
            reader
                .get_block(*reference)
                .map(|block| block.includes().to_vec())
        });
        let rows = (depth + 2) as usize;
        crate::window::Window::of(round, self.committee.len(), rows, &reached).encode()
    }

    /// The references of a block of `round` under the K-partial designs: the author's latest
    /// block first, then one block of each other author one round below, only leader blocks when
    /// the block may be sparse.
    fn kpartial_includes(&self, round: RoundNumber) -> Vec<BlockReference> {
        let below = round - 1;
        let own = *self.last_own_block.block.reference();
        let reader = self.storage.block_reader();
        // One block per other author one round below: of twins, the least, so that the choice
        // does not depend on the order the store returns them in.
        let mut others: Vec<BlockReference> = reader
            .get_blocks_by_round(below)
            .iter()
            .map(|block| *block.reference())
            .filter(|reference| reference.authority != self.authority)
            .collect();
        others.sort();
        others.dedup_by_key(|reference| reference.authority);
        let leaders: Vec<Authority> = self
            .committer
            .get_leaders(below)
            .map(|leaders| leaders.collect())
            .unwrap_or_default();
        let holds_leaders = !leaders.is_empty()
            && leaders.iter().all(|&leader| {
                leader == self.authority || others.iter().any(|o| o.authority == leader)
            });
        let sparse = matches!(self.design, Design::Kpartial { sparse: true, .. })
            && below > GENESIS_ROUND
            && own.round == below
            && !self.leads(self.authority, round)
            && holds_leaders
            && leaders.iter().any(|&leader| leader != self.authority);
        if sparse {
            others.retain(|o| leaders.contains(&o.authority));
        }
        let mut includes = vec![own];
        includes.extend(others);
        includes
    }

    /// The claims of a block of `round` under the K-partial designs: every leader block two
    /// rounds below that the author holds, with votes for it from a quorum one round below.
    fn kpartial_claims(&self, round: RoundNumber) -> Vec<BlockReference> {
        let Some(claimed) = round.checked_sub(2).filter(|&r| r > GENESIS_ROUND) else {
            return Vec::new();
        };
        let reader = self.storage.block_reader();
        let Some(leaders) = self.committer.get_leaders(claimed) else {
            return Vec::new();
        };
        let voters = reader.get_blocks_by_round(claimed + 1);
        let mut claims = Vec::new();
        for leader in leaders {
            let mut candidates: Vec<BlockReference> = reader
                .get_blocks_at_authority_round(leader, claimed)
                .iter()
                .map(|block| *block.reference())
                .collect();
            candidates.sort();
            if let Some(reference) = candidates.into_iter().find(|reference| {
                has_quorum_votes(&voters, reference, self.quorum_threshold(), &self.committee)
            }) {
                claims.push(reference);
            }
        }
        claims
    }

    /// Whether `authority` leads a slot of `round`.
    fn leads(&self, authority: Authority, round: RoundNumber) -> bool {
        self.committer
            .get_leaders(round)
            .is_some_and(|mut leaders| leaders.any(|leader| leader == authority))
    }

    /// Whether a block of `round` by `author` with these references and claims meets `SValid`
    /// under the K-partial designs, the rules that read the leader schedule included; always
    /// under the stock design.
    fn kpartial_valid(
        &self,
        author: Authority,
        round: RoundNumber,
        includes: &[BlockReference],
        claims: &[BlockReference],
    ) -> Result<(), String> {
        if self.design.is_stock() {
            return Ok(());
        }
        let shape = Shape::of(
            author,
            round,
            includes,
            claims,
            &self.committee,
            self.quorum_threshold(),
        )
        .map_err(|e| e.to_string())?;
        if shape == Shape::Sparse {
            if self.leads(author, round) {
                return Err("a sparse block by a leader of its round".to_string());
            }
            if let Some(other) = includes[1..]
                .iter()
                .find(|include| !self.leads(include.authority, include.round))
            {
                return Err(format!("a sparse block on {other}, which does not lead"));
            }
        }
        if let Some(claim) = claims
            .iter()
            .find(|claim| !self.leads(claim.authority, claim.round))
        {
            return Err(format!("a claim for {claim}, which does not lead"));
        }
        Ok(())
    }

    /// Whether other authors of f + 1 stake (the validity threshold) satisfy `holds`.
    fn others_hold(&self, mut holds: impl FnMut(Authority) -> bool) -> bool {
        let validity = self.committee.validity_threshold(self.quorum_threshold());
        let mut stake = StakeAggregator::new(validity);
        self.committee.authorities().any(|authority| {
            authority != self.authority && holds(authority) && stake.add(authority, &self.committee)
        })
    }

    /// Whether every one of `leaders` has a block of `round` held, or a block above `round` but
    /// none at it. A block is admitted with its causal history, which holds its author's
    /// previous block, so such a leader built no block of `round`.
    fn leaders_held_or_passed(&self, leaders: &[Authority], round: RoundNumber) -> bool {
        let reader = self.block_reader();
        leaders.iter().all(|&leader| {
            reader.block_exists_at_authority_round(leader, round)
                || reader.last_seen_by_authority(leader) > round
        })
    }

    /// Whether every leader block of `leader_round - 1` the replica holds, of a slot above
    /// `last_decided_round`, has votes from a quorum among the blocks of `leader_round`: the
    /// wait of D6, which never waits for votes on a leader block not held.
    fn votes_held(&self, leader_round: RoundNumber, last_decided_round: RoundNumber) -> bool {
        let Some(voted_round) = leader_round.checked_sub(1) else {
            return true;
        };
        if voted_round <= last_decided_round {
            return true;
        }
        let reader = self.block_reader();
        let leaders: Vec<Authority> = match self.committer.get_leaders(voted_round) {
            Some(leaders) => leaders.collect(),
            None => return true,
        };
        let held: Vec<BlockReference> = leaders
            .into_iter()
            .flat_map(|leader| reader.get_blocks_at_authority_round(leader, voted_round))
            .map(|block| *block.reference())
            .collect();
        if held.is_empty() {
            return true;
        }
        let voters = reader.get_blocks_by_round(leader_round);
        held.iter().all(|leader| {
            has_quorum_votes(&voters, leader, self.quorum_threshold(), &self.committee)
        })
    }

    /// Durably record the committed sub-dags, then hand them back to the caller.
    pub fn handle_committed_subdag(
        &mut self,
        committed: Vec<CommittedSubDag>,
    ) -> Vec<CommittedSubDag> {
        let commit_data: Vec<_> = committed.iter().map(CommitData::from).collect();
        self.storage.write_commits(&commit_data);
        let time_ns = C::timestamp_utc().as_nanos() as u64;
        for sub_dag in &committed {
            self.metrics.record_event(|| Event::Output {
                node: self.authority,
                leader: BlockId::from(&sub_dag.anchor),
                blocks: sub_dag
                    .blocks
                    .iter()
                    .map(|b| BlockId::from(b.reference()))
                    .collect(),
                time_ns,
            });
        }
        if let Design::Kpartial { depth, output, .. } = self.design {
            self.exclude(&committed, output.unwrap_or(depth));
        }
        committed
    }

    /// Under the K-partial designs, settle the own blocks the committed sub-DAGs leave out:
    /// leaders commit in increasing round, so once a leader of round `r` is output no later one
    /// outputs a block below `r − output` (`Order.Excluded`). The transactions of such an own
    /// block not output are proposed again, in the next block.
    fn exclude(&mut self, committed: &[CommittedSubDag], output: u64) {
        for sub_dag in committed {
            for block in &sub_dag.blocks {
                if block.author() == self.authority {
                    self.unoutput.remove(&block.round());
                }
            }
            let floor = sub_dag.anchor.round.saturating_sub(output);
            let kept = self.unoutput.split_off(&floor);
            let excluded = mem::replace(&mut self.unoutput, kept);
            for block in excluded.into_values() {
                let transactions: Vec<Transaction> = block.transactions().to_vec();
                let count = transactions.len() as u64;
                self.metrics.inc_excluded(count);
                let time_ns = C::timestamp_utc().as_nanos() as u64;
                self.metrics.record_event(|| Event::Excluded {
                    node: self.authority,
                    block: BlockId::from(block.reference()),
                    transactions: count,
                    time_ns,
                });
                if !transactions.is_empty() {
                    let serialized =
                        bincode::serialize(&transactions).expect("Payload serialization failed");
                    let position = self.storage.write_payload(&serialized);
                    self.block_handler.requeue_transactions(transactions.len());
                    self.pending
                        .push_back((position, MetaStatement::Payload(transactions)));
                }
            }
        }
    }

    pub fn take_recovered_committed_blocks(&mut self) -> HashSet<BlockReference> {
        self.recovered_committed_blocks
            .take()
            .expect("take_recovered_committed_blocks called twice")
    }

    pub fn block_reader(&self) -> &BlockReader {
        self.storage.block_reader()
    }

    pub fn storage(&self) -> &Storage {
        &self.storage
    }

    /// Consume the core and yield the owned [`Storage`]. Used at run shutdown so the
    /// storage can outlive the core (and the rest of its dropped state) — the run-result
    /// pipeline wants to keep storages alive until the exporter is done with them.
    pub fn into_storage(self) -> Storage {
        self.storage
    }

    pub fn last_own_block(&self) -> &Data<Block> {
        &self.last_own_block.block
    }

    pub fn last_proposed(&self) -> RoundNumber {
        self.last_own_block.block.round()
    }

    pub fn authority(&self) -> Authority {
        self.authority
    }

    pub fn block_handler(&self) -> &RealBlockHandler<C> {
        &self.block_handler
    }

    pub fn block_manager(&self) -> &BlockManager {
        &self.block_manager
    }

    pub fn block_handler_mut(&mut self) -> &mut RealBlockHandler<C> {
        &mut self.block_handler
    }

    pub fn committee(&self) -> &Arc<Committee> {
        &self.committee
    }
}

/// Whether the blocks of `voters` that reference `voted` come from authors of `quorum` stake.
fn has_quorum_votes<'a>(
    voters: impl IntoIterator<Item = &'a Data<Block>>,
    voted: &BlockReference,
    quorum: Stake,
    committee: &Committee,
) -> bool {
    let mut votes = StakeAggregator::new(quorum);
    voters
        .into_iter()
        .any(|voter| voter.includes().contains(voted) && votes.add(voter.author(), committee))
}

/// Append to `holders` the authors of `authors` not yet in it, none of them `own`, until it
/// holds `limit`.
fn add_holders(
    holders: &mut Vec<Authority>,
    authors: impl IntoIterator<Item = Authority>,
    own: Authority,
    limit: usize,
) {
    for author in authors {
        if holders.len() >= limit {
            return;
        }
        if author != own && !holders.contains(&author) {
            holders.push(author);
        }
    }
}
