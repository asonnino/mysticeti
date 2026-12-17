// Copyright (c) Mysten Labs, Inc.
// SPDX-License-Identifier: Apache-2.0

use std::{
    borrow::Borrow,
    cell::RefCell,
    collections::{BTreeMap, HashMap, HashSet},
    fmt::{self, Display},
    sync::Arc,
};

use crate::{
    leader::LeaderElector,
    protocol::{FastPath, Protocol},
    wave::Wave,
};
use dag::{
    authority::Authority,
    block::{Block, BlockReference, RoundNumber},
    committee::Stake,
    committee::{Committee, StakeAggregator},
    consensus::LeaderStatus,
    data::Data,
    storage::BlockReader,
};

/// The [`BaseCommitter`] contains the bare bone commit
/// logic. Once instantiated, the methods
/// `try_direct_decide` and `try_indirect_decide` can be
/// called at any time and any number of times
/// (idempotent) to determine whether a leader can be
/// committed or skipped.
pub(crate) struct BaseCommitter {
    committee: Arc<Committee>,
    block_reader: BlockReader,
    leader_elector: LeaderElector,
    direct_commit_quorum: Stake,
    direct_skip_quorum: Stake,
    certificate_quorum: Stake,
    fast_path: Option<FastPath>,
    anchor_link_size: Stake,
    pub(crate) wave: Wave,
    leader_offset: RoundNumber,
    /// Coin-elected leaders (asynchronous protocols, `leader_wait: false`).
    coin_leaders: bool,
    /// Causally closed block set the round queries are restricted to; `None` reads the DAG.
    view: Option<Arc<HashSet<BlockReference>>>,
    /// Cached [`Self::find_support`] results by slot round; a block's causal past never changes.
    support_cache: RefCell<SupportCache>,
}

type SupportCache =
    BTreeMap<RoundNumber, HashMap<(Authority, BlockReference), Option<BlockReference>>>;

impl BaseCommitter {
    pub(crate) fn new(
        committee: Arc<Committee>,
        block_reader: BlockReader,
        leader_elector: LeaderElector,
        protocol: &Protocol,
        leader_offset: RoundNumber,
        round_offset: RoundNumber,
    ) -> Self {
        Self {
            committee,
            block_reader,
            leader_elector,
            direct_commit_quorum: protocol.direct_commit_quorum,
            direct_skip_quorum: protocol.direct_skip_quorum,
            certificate_quorum: protocol.certificate_quorum,
            fast_path: protocol.fast_path,
            anchor_link_size: protocol.anchor_link_size,
            wave: Wave::new(
                protocol.wave_length,
                round_offset,
                protocol.merged_certificates,
            ),
            leader_offset,
            coin_leaders: !protocol.leader_wait,
            view: None,
            support_cache: RefCell::default(),
        }
    }

    /// A copy of this committer deciding over `view` alone.
    pub(crate) fn restricted_to(&self, view: Arc<HashSet<BlockReference>>) -> Self {
        Self {
            committee: self.committee.clone(),
            block_reader: self.block_reader.clone(),
            leader_elector: self.leader_elector,
            direct_commit_quorum: self.direct_commit_quorum,
            direct_skip_quorum: self.direct_skip_quorum,
            certificate_quorum: self.certificate_quorum,
            fast_path: self.fast_path,
            anchor_link_size: self.anchor_link_size,
            wave: self.wave,
            leader_offset: self.leader_offset,
            coin_leaders: self.coin_leaders,
            view: Some(view),
            support_cache: RefCell::default(),
        }
    }

    // Only the round queries need the view: `get_block` and `linked` follow
    // includes, which never leave a causally closed view.
    fn blocks_by_round(&self, round: RoundNumber) -> Vec<Data<Block>> {
        let mut blocks = self.block_reader.get_blocks_by_round(round);
        if let Some(view) = &self.view {
            blocks.retain(|block| view.contains(block.reference()));
        }
        blocks
    }

    fn blocks_at_authority_round(
        &self,
        authority: Authority,
        round: RoundNumber,
    ) -> Vec<Data<Block>> {
        let mut blocks = self
            .block_reader
            .get_blocks_at_authority_round(authority, round);
        if let Some(view) = &self.view {
            blocks.retain(|block| view.contains(block.reference()));
        }
        blocks
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub(crate) fn leader_offset(&self) -> RoundNumber {
        self.leader_offset
    }

    #[cfg(test)]
    fn new_for_test(
        committee: &Arc<Committee>,
        block_reader: BlockReader,
        wave_length: RoundNumber,
        leader_offset: RoundNumber,
    ) -> Self {
        let total = committee.total_stake();
        let quorum = 2 * total / 3 + 1;
        let protocol = Protocol {
            direct_commit_quorum: quorum,
            direct_skip_quorum: quorum,
            certificate_quorum: quorum,
            quorum_threshold: quorum,
            fast_path: None,
            anchor_link_size: 1,
            wave_length,
            merged_certificates: wave_length == 2,
            steelhead: None,
            leader_count: std::num::NonZeroUsize::new(1).unwrap(),
            pipeline: false,
            leader_wait: false,
            require_crypto: false,
        };
        BaseCommitter::new(
            committee.clone(),
            block_reader,
            LeaderElector::new(committee.len()),
            &protocol,
            leader_offset,
            0,
        )
    }

    /// Enable the optimistic fast path on a test committer.
    #[cfg(test)]
    fn with_fast_path(mut self, fast_path: FastPath) -> Self {
        self.fast_path = Some(fast_path);
        self
    }

    /// Lead every round-robin slot of this committer by `leader`.
    pub(crate) fn fix_leader(&mut self, leader: Authority) {
        assert_eq!(
            self.leader_offset, 0,
            "a fixed leader needs one leader per round"
        );
        self.leader_elector = self.leader_elector.with_fixed_leader(leader);
    }

    /// The leader-elect protocol is offset by `leader_offset` to ensure that different
    /// committers with different leader offsets elect different leaders for the same round number.
    /// This function returns `None` if there are no leaders for the specified round.
    pub(crate) fn elect_leader(&self, round: RoundNumber) -> Option<Authority> {
        if !self.wave.is_leader_round(round) {
            return None;
        }
        let offset = self.leader_offset as RoundNumber;
        if self.coin_leaders {
            return Some(self.leader_elector.elect_fake_coin_leader(round + offset));
        }
        Some(self.leader_elector.elect_leader(round + offset))
    }

    /// Find which block is supported at (author, round) by the given block.
    /// Blocks can indirectly reference multiple other blocks at (author, round), but only one
    /// block at (author, round) will be supported by the given block.
    fn find_support(
        &self,
        (author, round): (Authority, RoundNumber),
        from: &Data<Block>,
    ) -> Option<BlockReference> {
        if from.round() < round {
            return None;
        }
        let key = (author, *from.reference());
        let cached = self
            .support_cache
            .borrow()
            .get(&round)
            .and_then(|slots| slots.get(&key).copied());
        if let Some(support) = cached {
            return support;
        }
        let support = self.search_support((author, round), from);
        self.support_cache
            .borrow_mut()
            .entry(round)
            .or_default()
            .insert(key, support);
        support
    }

    /// The uncached depth-first search behind [`Self::find_support`].
    fn search_support(
        &self,
        (author, round): (Authority, RoundNumber),
        from: &Data<Block>,
    ) -> Option<BlockReference> {
        for include in from.includes() {
            // Weak links may point to blocks with lower round numbers than strong links.
            if include.round() < round {
                continue;
            }
            if include.author_round() == (author, round) {
                return Some(*include);
            }
            let include = self
                .block_reader
                .get_block(*include)
                .expect("We should have the whole sub-dag by now");
            if let Some(support) = self.find_support((author, round), &include) {
                return Some(support);
            }
        }
        None
    }

    /// Drop the cached supports of slots below `round`.
    pub(crate) fn prune_support_cache(&self, round: RoundNumber) {
        let mut cache = self.support_cache.borrow_mut();
        while let Some(entry) = cache.first_entry()
            && *entry.key() < round
        {
            entry.remove();
        }
    }

    /// Check whether the specified block (`potential_certificate`) is a vote for
    /// the specified leader (`leader_block`).
    fn is_vote(&self, potential_vote: &Data<Block>, leader_block: &Data<Block>) -> bool {
        let (author, round) = leader_block.author_round();
        self.find_support((author, round), potential_vote) == Some(*leader_block.reference())
    }

    /// Check whether `votes` holds a `quorum` of distinct-author votes for
    /// `leader_block`, i.e. whether they form a certificate for it.
    fn is_certificate<I, B>(&self, votes: I, leader_block: &Data<Block>, quorum: Stake) -> bool
    where
        I: IntoIterator<Item = B>,
        B: Borrow<Data<Block>>,
    {
        let mut votes_stake_aggregator = StakeAggregator::new(quorum);
        for vote in votes {
            let vote = vote.borrow();
            if self.is_vote(vote, leader_block) {
                // Merged protocols never traced per vote; keep their hot path unchanged.
                if !self.wave.merged_certificates() {
                    tracing::trace!("[{self}] {vote:?} is a vote for {leader_block:?}");
                }
                if votes_stake_aggregator.add(vote.author(), &self.committee) {
                    return true;
                }
            }
        }
        false
    }

    /// Check whether the specified decision-round block references a certificate for
    /// `leader_block` (the vote-and-certify pattern).
    fn carries_certificate(
        &self,
        decision_block: &Data<Block>,
        leader_block: &Data<Block>,
    ) -> bool {
        let votes = decision_block.includes().iter().map(|reference| {
            self.block_reader
                .get_block(*reference)
                .expect("We should have the whole sub-dag by now")
        });
        if self.is_certificate(votes, leader_block, self.certificate_quorum) {
            tracing::trace!(
                "[{self}] {decision_block:?} carries a certificate for {leader_block:?}"
            );
            return true;
        }
        false
    }

    /// Decide the status of a target leader from the specified anchor, applying the
    /// graded indirect rule: commit the leader block with a certified link to the
    /// anchor; else, for fast-path protocols, commit the leader block backed by a weak
    /// quorum of anchor-linked votes; else skip the target leader.
    fn decide_leader_from_anchor(
        &self,
        anchor: &Data<Block>,
        leader: Authority,
        leader_round: RoundNumber,
        wave: Wave,
    ) -> LeaderStatus {
        // Get the block(s) proposed by the leader. There could be more than one leader block
        // per round (produced by a Byzantine leader).
        let leader_blocks = self.blocks_at_authority_round(leader, leader_round);

        // Get all blocks that could be potential certificates for the target leader. These blocks
        // are in the decision round of the target leader and are linked to the anchor.
        let wave_number = wave.number(leader_round);
        let decision_round = wave.decision_round(wave_number);
        let decision_blocks = self.blocks_by_round(decision_round);

        // Find the leader block whose certificate is linked to the anchor: with
        // merged certificates, an `anchor_link_size` quorum of anchor-linked votes;
        // otherwise, `anchor_link_size` anchor-linked certificate-carrying blocks.
        // A weak (sub-majority) quorum lets two equivocating twins both qualify,
        // so break ties deterministically by digest.
        let certified = leader_blocks.iter().filter(|leader_block| {
            if wave.merged_certificates() {
                let linked_votes = decision_blocks
                    .iter()
                    .filter(|block| self.block_reader.linked(anchor, block));
                return self.is_certificate(linked_votes, leader_block, self.anchor_link_size);
            }
            let mut aggregator = StakeAggregator::new(self.anchor_link_size);
            decision_blocks.iter().any(|block| {
                self.block_reader.linked(anchor, block)
                    && self.carries_certificate(block, leader_block)
                    && aggregator.add(block.author(), &self.committee)
            })
        });
        let commit = certified.min_by_key(|leader_block| leader_block.reference().digest);

        tracing::trace!("[{self}] leader {leader} is decided by anchor {anchor:?}");
        if let Some(block) = commit {
            return LeaderStatus::IndirectCommit(block.clone());
        }

        // Second rung (fast-path protocols only): commit the leader block backed by a
        // weak quorum of votes linked to the anchor. As on the certificate rung, two
        // equivocating leader blocks can both qualify (a slow commit does not starve
        // conflicts of votes), so ties are broken deterministically by digest.
        if let Some(fast_path) = &self.fast_path {
            let voting_round = wave.voting_round(wave_number);
            let voting_blocks = self.blocks_by_round(voting_round);
            let weak_commit = leader_blocks
                .into_iter()
                .filter(|leader_block| {
                    let mut aggregator = StakeAggregator::new(fast_path.weak_indirect_quorum);
                    voting_blocks.iter().any(|block| {
                        self.block_reader.linked(anchor, block)
                            && self.is_vote(block, leader_block)
                            && aggregator.add(block.author(), &self.committee)
                    })
                })
                .min_by_key(|leader_block| leader_block.reference().digest);
            if let Some(block) = weak_commit {
                return LeaderStatus::IndirectCommit(block);
            }
        }

        LeaderStatus::IndirectSkip(leader, leader_round)
    }

    /// Check whether the specified leader has enough blames (`direct_skip_quorum` non-votes
    /// among the voting-round blocks) to be directly skipped.
    fn enough_leader_blame(
        &self,
        voting_blocks: &[Data<Block>],
        leader: Authority,
        leader_round: RoundNumber,
    ) -> bool {
        let mut aggregator = StakeAggregator::new(self.direct_skip_quorum);
        for voting_block in voting_blocks {
            let voter = voting_block.reference().authority;
            if self
                .find_support((leader, leader_round), voting_block)
                .is_none()
            {
                tracing::trace!(
                    "[{self}] {voting_block:?} is a blame for leader {}",
                    leader.with_round(leader_round)
                );
                if aggregator.add(voter, &self.committee) {
                    return true;
                }
            }
        }
        false
    }

    /// Check whether the specified leader has enough support to be directly
    /// committed: with merged certificates, a `direct_commit_quorum` certificate of
    /// decision-round votes; otherwise, `direct_commit_quorum` certificate-carrying
    /// blocks at the decision round.
    fn enough_leader_support(
        &self,
        decision_round: RoundNumber,
        leader_block: &Data<Block>,
        wave: Wave,
    ) -> bool {
        let decision_blocks = self.blocks_by_round(decision_round);

        if wave.merged_certificates() {
            let votes = decision_blocks.iter();
            return self.is_certificate(votes, leader_block, self.direct_commit_quorum);
        }

        let mut certificate_stake_aggregator = StakeAggregator::new(self.direct_commit_quorum);
        for decision_block in &decision_blocks {
            let authority = decision_block.reference().authority;
            if self.carries_certificate(decision_block, leader_block)
                && certificate_stake_aggregator.add(authority, &self.committee)
            {
                return true;
            }
        }
        false
    }

    /// Check whether the specified leader has enough votes at the voting round to be
    /// fast-committed. Always false for protocols without a fast path.
    fn enough_fast_path_support(
        &self,
        voting_blocks: &[Data<Block>],
        leader_block: &Data<Block>,
    ) -> bool {
        let Some(fast_path) = &self.fast_path else {
            return false;
        };
        let mut votes_stake_aggregator = StakeAggregator::new(fast_path.commit_quorum);
        for voting_block in voting_blocks {
            let authority = voting_block.reference().authority;
            if self.is_vote(voting_block, leader_block)
                && votes_stake_aggregator.add(authority, &self.committee)
            {
                return true;
            }
        }
        false
    }

    /// Apply the indirect decision rule to the specified leader to see whether we can
    /// indirect-commit or indirect-skip it.
    #[tracing::instrument(
        level = "debug",
        skip_all,
        fields(leader = %leader.with_round(leader_round))
    )]
    #[inline]
    pub(crate) fn try_indirect_decide<'a>(
        &self,
        leader: Authority,
        leader_round: RoundNumber,
        leaders: impl Iterator<Item = &'a LeaderStatus>,
        wave: Wave,
    ) -> LeaderStatus {
        // The anchor is the first committed leader with round higher than the decision round of the
        // target leader. We must stop the iteration upon encountering an undecided leader.
        let anchors = leaders.filter(|x| leader_round + wave.length() <= x.round());

        for anchor in anchors {
            tracing::trace!(
                "[{self}] Trying to indirect-decide {} using anchor {anchor}",
                leader.with_round(leader_round),
            );
            match anchor {
                LeaderStatus::DirectCommit(anchor) | LeaderStatus::IndirectCommit(anchor) => {
                    return self.decide_leader_from_anchor(anchor, leader, leader_round, wave);
                }
                LeaderStatus::DirectSkip(..) | LeaderStatus::IndirectSkip(..) => (),
                LeaderStatus::Undecided(..) => break,
            }
        }

        LeaderStatus::Undecided(leader, leader_round)
    }

    /// Apply the direct decision rule to the specified leader to see whether we can direct-commit
    /// or direct-skip it.
    #[tracing::instrument(
        level = "debug",
        skip_all,
        fields(leader = %leader.with_round(leader_round))
    )]
    #[inline]
    pub(crate) fn try_direct_decide(
        &self,
        leader: Authority,
        leader_round: RoundNumber,
        wave: Wave,
    ) -> LeaderStatus {
        let wave_number = wave.number(leader_round);
        let voting_round = wave.voting_round(wave_number);
        let decision_round = wave.decision_round(wave_number);

        let voting_blocks = self.blocks_by_round(voting_round);

        // Check whether the leader has enough blame. That is, whether there are
        // `direct_skip_quorum` non-votes for that leader (which ensure there will never
        // be a certificate for that leader).
        if self.enough_leader_blame(&voting_blocks, leader, leader_round) {
            return LeaderStatus::DirectSkip(leader, leader_round);
        }

        // Check whether the leader(s) has enough support: `fast_path.commit_quorum`
        // votes at the voting round (fast path, when configured) or
        // `direct_commit_quorum` certificates at the decision round. Note that there
        // could be more than one leader block (created by Byzantine leaders).
        let leader_blocks = self.blocks_at_authority_round(leader, leader_round);
        let mut supported = leader_blocks.into_iter().filter(|leader_block| {
            self.enough_fast_path_support(&voting_blocks, leader_block)
                || self.enough_leader_support(decision_round, leader_block, wave)
        });
        let first = supported.next();
        if supported.next().is_some() {
            panic!(
                "[{self}] More than one certified block for {}",
                leader.with_round(leader_round)
            )
        }

        first
            .map(LeaderStatus::DirectCommit)
            .unwrap_or_else(|| LeaderStatus::Undecided(leader, leader_round))
    }
}

impl Display for BaseCommitter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "Committer-L{}-R{}",
            self.leader_offset,
            self.wave.round_offset(),
        )
    }
}

#[cfg(test)]
mod tests {

    use std::num::NonZeroUsize;

    use dag::{
        authority::Authority,
        block::Block,
        consensus::LeaderStatus,
        crypto::BlockDigest,
        data::Data,
        storage::Storage,
        test_util::{build_dag, build_dag_layer, committee, insert_test_block},
    };

    use crate::{
        base::BaseCommitter,
        leader::LeaderElector,
        protocol::{FastPath, Protocol},
        wave::Wave,
    };

    /// `elect_leader` returns `None` outside leader rounds.
    #[test]
    fn elect_leader_none_at_non_leader_round() {
        let committee = committee(4);
        let storage = Storage::new_for_test(&committee);
        let committer =
            BaseCommitter::new_for_test(&committee, storage.block_reader().clone(), 3, 0);
        // wave_length = 3, round_offset = 0 → leader rounds {0, 3, 6, ...}.
        assert!(committer.elect_leader(0).is_some());
        assert!(committer.elect_leader(1).is_none());
        assert!(committer.elect_leader(2).is_none());
        assert!(committer.elect_leader(3).is_some());
        assert!(committer.elect_leader(4).is_none());
        assert!(committer.elect_leader(6).is_some());
    }

    /// `leader_offset` shifts the elected authority within the round-robin schedule.
    #[test]
    fn elect_leader_offset_shifts_authority() {
        let committee = committee(4);
        let storage = Storage::new_for_test(&committee);
        let committer_offset_zero =
            BaseCommitter::new_for_test(&committee, storage.block_reader().clone(), 3, 0);
        let committer_offset_one =
            BaseCommitter::new_for_test(&committee, storage.block_reader().clone(), 3, 1);
        assert_ne!(
            committer_offset_zero.elect_leader(3),
            committer_offset_one.elect_leader(3),
        );
    }

    /// `find_support` returns the direct include when one points at the target slot.
    #[test]
    fn find_support_direct_include() {
        let committee = committee(4);
        let mut storage = Storage::new_for_test(&committee);
        build_dag(&committee, &mut storage, None, 2);
        let committer =
            BaseCommitter::new_for_test(&committee, storage.block_reader().clone(), 3, 0);

        let block_at_2 = storage
            .block_reader()
            .get_blocks_at_authority_round(Authority::from(0u64), 2)
            .into_iter()
            .next()
            .unwrap();

        let reference = committer
            .find_support((Authority::from(1u64), 1), &block_at_2)
            .expect("fully connected DAG must include round-1 (auth=1)");
        assert_eq!(reference.authority, Authority::from(1u64));
        assert_eq!(reference.round, 1);
    }

    /// `find_support` walks transitively through includes.
    #[test]
    fn find_support_transitive_walk() {
        let committee = committee(4);
        let mut storage = Storage::new_for_test(&committee);
        build_dag(&committee, &mut storage, None, 3);
        let committer =
            BaseCommitter::new_for_test(&committee, storage.block_reader().clone(), 3, 0);

        let block_at_3 = storage
            .block_reader()
            .get_blocks_at_authority_round(Authority::from(0u64), 3)
            .into_iter()
            .next()
            .unwrap();

        // The round-3 block's direct includes are at round 2; finding (1, 1) requires
        // walking through one of those round-2 blocks to locate the round-1 reference.
        let reference = committer
            .find_support((Authority::from(1u64), 1), &block_at_3)
            .expect("transitive walk must locate the round-1 (auth=1) block");
        assert_eq!(reference.authority, Authority::from(1u64));
        assert_eq!(reference.round, 1);
    }

    /// `find_support` returns `None` when the source block is below the target round.
    #[test]
    fn find_support_below_target_round_returns_none() {
        let committee = committee(4);
        let mut storage = Storage::new_for_test(&committee);
        build_dag(&committee, &mut storage, None, 1);
        let committer =
            BaseCommitter::new_for_test(&committee, storage.block_reader().clone(), 3, 0);

        let block_at_1 = storage
            .block_reader()
            .get_blocks_at_authority_round(Authority::from(0u64), 1)
            .into_iter()
            .next()
            .unwrap();

        assert!(
            committer
                .find_support((Authority::from(1u64), 2), &block_at_1)
                .is_none(),
        );
    }

    /// `is_certificate` aggregates distinct-author votes against the given quorum.
    #[test]
    fn is_certificate_counts_distinct_vote_quorum() {
        let committee = committee(4);
        let mut storage = Storage::new_for_test(&committee);
        build_dag(&committee, &mut storage, None, 3);
        let committer =
            BaseCommitter::new_for_test(&committee, storage.block_reader().clone(), 2, 0);

        let leader_block = storage
            .block_reader()
            .get_blocks_at_authority_round(Authority::from(0u64), 2)
            .into_iter()
            .next()
            .unwrap();
        let votes = storage.block_reader().get_blocks_by_round(3);

        // A fully-connected round of 4 votes reaches quorum 4 but not 5.
        assert!(committer.is_certificate(votes.iter(), &leader_block, 4));
        assert!(!committer.is_certificate(votes.iter(), &leader_block, 5));
    }

    /// At `wave_length = 3`, a fully-connected DAG produces a strong-quorum of votes
    /// under each decision-round block, so every decision-round block carries a
    /// certificate.
    #[test]
    fn carries_certificate_wave_length_three_full_dag() {
        let committee = committee(4);
        let mut storage = Storage::new_for_test(&committee);
        build_dag(&committee, &mut storage, None, 5);
        let committer =
            BaseCommitter::new_for_test(&committee, storage.block_reader().clone(), 3, 0);

        let leader_block = storage
            .block_reader()
            .get_blocks_at_authority_round(Authority::from(0u64), 3)
            .into_iter()
            .next()
            .unwrap();
        let certificate_candidate = storage
            .block_reader()
            .get_blocks_at_authority_round(Authority::from(1u64), 5)
            .into_iter()
            .next()
            .unwrap();

        assert!(committer.carries_certificate(&certificate_candidate, &leader_block));
    }

    /// `enough_leader_blame` is `true` when every non-leader voter omits the leader.
    #[test]
    fn enough_leader_blame_when_all_non_leader_voters_blame() {
        let committee = committee(4);
        let mut storage = Storage::new_for_test(&committee);

        let leader_round = 3;
        let references_at_leader = build_dag(&committee, &mut storage, None, leader_round);
        let leader = Authority::from(0u64);
        let references_without_leader: Vec<_> = references_at_leader
            .into_iter()
            .filter(|reference| reference.authority != leader)
            .collect();
        let connections = committee
            .authorities()
            .filter(|&authority| authority != leader)
            .map(|authority| (authority, references_without_leader.clone()))
            .collect();
        build_dag_layer(connections, &mut storage);

        let committer =
            BaseCommitter::new_for_test(&committee, storage.block_reader().clone(), 3, 0);
        let voting_blocks = storage.block_reader().get_blocks_by_round(4);
        assert!(committer.enough_leader_blame(&voting_blocks, leader, leader_round));
    }

    /// `enough_leader_support` is `true` for a fully-connected DAG.
    #[test]
    fn enough_leader_support_when_full_dag() {
        let committee = committee(4);
        let mut storage = Storage::new_for_test(&committee);
        build_dag(&committee, &mut storage, None, 5);
        let committer =
            BaseCommitter::new_for_test(&committee, storage.block_reader().clone(), 3, 0);

        let leader = Authority::from(0u64);
        let leader_block = storage
            .block_reader()
            .get_blocks_at_authority_round(leader, 3)
            .into_iter()
            .next()
            .unwrap();
        assert!(committer.enough_leader_support(5, &leader_block, committer.wave));
    }

    /// `try_direct_decide` issues `DirectCommit` on a fully-connected DAG.
    #[test]
    fn try_direct_decide_commits_on_full_dag() {
        let committee = committee(4);
        let mut storage = Storage::new_for_test(&committee);
        build_dag(&committee, &mut storage, None, 5);
        let committer =
            BaseCommitter::new_for_test(&committee, storage.block_reader().clone(), 3, 0);

        let leader = committer.elect_leader(3).unwrap();
        match committer.try_direct_decide(leader, 3, committer.wave) {
            LeaderStatus::DirectCommit(block) => assert_eq!(block.author(), leader),
            other => panic!("expected DirectCommit, got {other:?}"),
        }
    }

    /// `try_direct_decide` issues `DirectSkip` when the leader is unanimously blamed.
    #[test]
    fn try_direct_decide_skips_when_leader_omitted() {
        let committee = committee(4);
        let mut storage = Storage::new_for_test(&committee);

        let references_at_leader = build_dag(&committee, &mut storage, None, 3);
        // Round-robin: round 3 → authority 3.
        let leader = committee.authorities().nth(3).unwrap();
        let references_without_leader: Vec<_> = references_at_leader
            .into_iter()
            .filter(|reference| reference.authority != leader)
            .collect();
        let voting_connections = committee
            .authorities()
            .filter(|&authority| authority != leader)
            .map(|authority| (authority, references_without_leader.clone()))
            .collect();
        let references_at_voting_round = build_dag_layer(voting_connections, &mut storage);
        build_dag(
            &committee,
            &mut storage,
            Some(references_at_voting_round),
            5,
        );

        let committer =
            BaseCommitter::new_for_test(&committee, storage.block_reader().clone(), 3, 0);
        match committer.try_direct_decide(leader, 3, committer.wave) {
            LeaderStatus::DirectSkip(skipped, round) => {
                assert_eq!(skipped, leader);
                assert_eq!(round, 3);
            }
            other => panic!("expected DirectSkip, got {other:?}"),
        }
    }

    /// `try_direct_decide` reports `Undecided` when neither support nor blame reaches quorum.
    #[test]
    fn try_direct_decide_undecided_on_insufficient_dag() {
        let committee = committee(4);
        let mut storage = Storage::new_for_test(&committee);
        // DAG only reaches the leader round → nothing has voted yet.
        build_dag(&committee, &mut storage, None, 3);
        let committer =
            BaseCommitter::new_for_test(&committee, storage.block_reader().clone(), 3, 0);

        let leader = committer.elect_leader(3).unwrap();
        match committer.try_direct_decide(leader, 3, committer.wave) {
            LeaderStatus::Undecided(authority, round) => {
                assert_eq!(authority, leader);
                assert_eq!(round, 3);
            }
            other => panic!("expected Undecided, got {other:?}"),
        }
    }

    /// With a fast path, a quorum of votes at the voting round direct-commits the
    /// leader even though the decision round is absent; without a fast path the same
    /// DAG stays `Undecided`.
    #[test]
    fn try_direct_decide_fast_commits_at_voting_round() {
        let committee = committee(4);
        let mut storage = Storage::new_for_test(&committee);
        // DAG stops at the voting round: votes exist, certificates cannot.
        build_dag(&committee, &mut storage, None, 4);

        let fast_committer =
            BaseCommitter::new_for_test(&committee, storage.block_reader().clone(), 3, 0)
                .with_fast_path(FastPath {
                    commit_quorum: 3,
                    weak_indirect_quorum: 2,
                });
        let slow_committer =
            BaseCommitter::new_for_test(&committee, storage.block_reader().clone(), 3, 0);

        let leader = fast_committer.elect_leader(3).unwrap();
        match fast_committer.try_direct_decide(leader, 3, fast_committer.wave) {
            LeaderStatus::DirectCommit(block) => assert_eq!(block.author(), leader),
            other => panic!("expected DirectCommit, got {other:?}"),
        }
        match slow_committer.try_direct_decide(leader, 3, slow_committer.wave) {
            LeaderStatus::Undecided(authority, round) => {
                assert_eq!(authority, leader);
                assert_eq!(round, 3);
            }
            other => panic!("expected Undecided, got {other:?}"),
        }
    }

    /// With no certificate at the decision round, a weak quorum of anchor-linked votes
    /// indirect-commits the leader (second rung of the graded rule); without a fast
    /// path the same DAG indirect-skips.
    #[test]
    fn decide_leader_from_anchor_weak_quorum_commits() {
        let committee = committee(4);
        let mut storage = Storage::new_for_test(&committee);

        let leader_round = 3;
        let references_at_leader = build_dag(&committee, &mut storage, None, leader_round);
        // Round-robin: round 3 → authority 3.
        let leader = committee.authorities().nth(3).unwrap();
        let references_without_leader: Vec<_> = references_at_leader
            .iter()
            .copied()
            .filter(|reference| reference.authority != leader)
            .collect();

        // Voting round: authorities 0 and 1 vote for the leader; 2 and 3 blame it.
        // Two votes clear the weak quorum (2) but not the certificate quorum (3).
        let voters = [
            committee.authorities().next().unwrap(),
            committee.authorities().nth(1).unwrap(),
        ];
        let voting_connections = committee
            .authorities()
            .map(|authority| {
                let parents = if voters.contains(&authority) {
                    references_at_leader.clone()
                } else {
                    references_without_leader.clone()
                };
                (authority, parents)
            })
            .collect();
        let references_at_voting_round = build_dag_layer(voting_connections, &mut storage);

        // Decision and anchor rounds are fully connected: every decision block carries
        // only the two votes (no certificate) and the anchor links every voting block.
        build_dag(
            &committee,
            &mut storage,
            Some(references_at_voting_round),
            6,
        );
        let anchor = storage
            .block_reader()
            .get_blocks_at_authority_round(committee.authorities().next().unwrap(), 6)
            .into_iter()
            .next()
            .unwrap();

        let fast_committer =
            BaseCommitter::new_for_test(&committee, storage.block_reader().clone(), 3, 0)
                .with_fast_path(FastPath {
                    commit_quorum: 3,
                    weak_indirect_quorum: 2,
                });
        let slow_committer =
            BaseCommitter::new_for_test(&committee, storage.block_reader().clone(), 3, 0);

        match fast_committer.decide_leader_from_anchor(
            &anchor,
            leader,
            leader_round,
            fast_committer.wave,
        ) {
            LeaderStatus::IndirectCommit(block) => assert_eq!(block.author(), leader),
            other => panic!("expected IndirectCommit, got {other:?}"),
        }
        match slow_committer.decide_leader_from_anchor(
            &anchor,
            leader,
            leader_round,
            slow_committer.wave,
        ) {
            LeaderStatus::IndirectSkip(authority, round) => {
                assert_eq!(authority, leader);
                assert_eq!(round, leader_round);
            }
            other => panic!("expected IndirectSkip, got {other:?}"),
        }
    }

    #[test]
    fn decide_leader_from_anchor_commits_min_digest_twin() {
        let committee = committee(6);
        let mut storage = Storage::new_for_test(&committee);

        // Round 1: fully connected layer over genesis.
        let round_1 = build_dag(&committee, &mut storage, None, 1);

        // Round 2 (leader round): the leader equivocates with two twins carrying
        // distinct digests; the other authorities propose normal blocks.
        let leader = Authority::from(5u64);
        let normal_round_2 = build_dag_layer(
            (0..5u64)
                .map(|authority| (Authority::from(authority), round_1.clone()))
                .collect(),
            &mut storage,
        );
        let twin_a_digest = BlockDigest::from([1u8; 32]);
        let twin_b_digest = BlockDigest::from([2u8; 32]);
        let twin_a = insert_test_block(
            Block::new_for_test(leader, 2, round_1.clone()).with_digest(twin_a_digest),
            &mut storage,
        );
        let twin_b = insert_test_block(
            Block::new_for_test(leader, 2, round_1).with_digest(twin_b_digest),
            &mut storage,
        );

        // Round 3 (decision round, which coincides with the voting round at
        // `wave_length == 2`): authorities 0, 1, 2 vote for twin A; 3, 4, 5 for twin B.
        // Each side is a weak quorum (3), so both twins pass the certificate rung.
        let mut parents_a = normal_round_2.clone();
        parents_a.push(twin_a);
        let mut parents_b = normal_round_2;
        parents_b.push(twin_b);
        let round_3 = build_dag_layer(
            (0..6u64)
                .map(|authority| {
                    let parents = if authority < 3 {
                        parents_a.clone()
                    } else {
                        parents_b.clone()
                    };
                    (Authority::from(authority), parents)
                })
                .collect(),
            &mut storage,
        );

        // Round 4 (anchor round): fully connected, so the anchor links every vote.
        build_dag(&committee, &mut storage, Some(round_3), 4);
        let anchor = storage
            .block_reader()
            .get_blocks_at_authority_round(leader, 4)
            .into_iter()
            .next()
            .unwrap();

        let protocol = Protocol::blue_bottle_partially_synchronous(
            committee.total_stake(),
            NonZeroUsize::new(1).unwrap(),
        );
        let committer = BaseCommitter::new(
            committee.clone(),
            storage.block_reader().clone(),
            LeaderElector::new(committee.len()),
            &protocol,
            0,
            0,
        );

        match committer.decide_leader_from_anchor(&anchor, leader, 2, committer.wave) {
            LeaderStatus::IndirectCommit(block) => {
                assert_eq!(block.author(), leader);
                assert_eq!(block.reference().digest, twin_a_digest);
            }
            other => panic!("expected IndirectCommit, got {other:?}"),
        }
    }

    /// Async Blue Bottle committer over a 6-validator committee (strong quorum 5,
    /// weak quorum 3), with round-robin leaders standing in for the coin.
    fn blue_bottle_async_committer(
        committee: &std::sync::Arc<dag::committee::Committee>,
        storage: &Storage,
    ) -> BaseCommitter {
        let protocol = Protocol::blue_bottle_asynchronous(
            committee.total_stake(),
            NonZeroUsize::new(1).unwrap(),
        );
        BaseCommitter::new(
            committee.clone(),
            storage.block_reader().clone(),
            LeaderElector::new(committee.len()),
            &protocol,
            0,
            0,
        )
    }

    /// Async Blue Bottle: a fully-connected DAG holds a strong certificate (5 of 6
    /// decision-round votes) at round `r + 2`, so the leader direct-commits.
    #[test]
    fn blue_bottle_async_direct_commits_on_full_dag() {
        let committee = committee(6);
        let mut storage = Storage::new_for_test(&committee);
        build_dag(&committee, &mut storage, None, 5);
        let committer = blue_bottle_async_committer(&committee, &storage);

        let leader = committer.elect_leader(3).unwrap();
        match committer.try_direct_decide(leader, 3, committer.wave) {
            LeaderStatus::DirectCommit(block) => assert_eq!(block.author(), leader),
            other => panic!("expected DirectCommit, got {other:?}"),
        }
    }

    /// Async Blue Bottle: 5 of 6 decision-round blocks without a path to the leader
    /// form the slot-blame witness, so the leader direct-skips.
    #[test]
    fn blue_bottle_async_direct_skips_when_leader_omitted() {
        let committee = committee(6);
        let mut storage = Storage::new_for_test(&committee);

        let references_at_leader = build_dag(&committee, &mut storage, None, 3);
        // Round-robin: round 3 → authority 3.
        let leader = committee.authorities().nth(3).unwrap();
        let references_without_leader: Vec<_> = references_at_leader
            .into_iter()
            .filter(|reference| reference.authority != leader)
            .collect();
        let boost_connections = committee
            .authorities()
            .map(|authority| (authority, references_without_leader.clone()))
            .collect();
        let references_at_boost_round = build_dag_layer(boost_connections, &mut storage);
        build_dag(&committee, &mut storage, Some(references_at_boost_round), 5);

        let committer = blue_bottle_async_committer(&committee, &storage);
        match committer.try_direct_decide(leader, 3, committer.wave) {
            LeaderStatus::DirectSkip(skipped, round) => {
                assert_eq!(skipped, leader);
                assert_eq!(round, 3);
            }
            other => panic!("expected DirectSkip, got {other:?}"),
        }
    }

    /// Async Blue Bottle DAG where only the first `supporter_count` authorities keep
    /// a path to the round-3 leader through the decision round, under a fully-linked
    /// anchor at round 6.
    fn blue_bottle_async_partial_support(
        committee: &std::sync::Arc<dag::committee::Committee>,
        supporter_count: usize,
    ) -> (Storage, Data<Block>, Authority) {
        let mut storage = Storage::new_for_test(committee);

        let leader_round = 3;
        let references_at_leader = build_dag(committee, &mut storage, None, leader_round);
        // Round-robin: round 3 → authority 3.
        let leader = committee.authorities().nth(3).unwrap();
        let references_without_leader: Vec<_> = references_at_leader
            .iter()
            .copied()
            .filter(|reference| reference.authority != leader)
            .collect();

        // Boost round: only the supporters keep a path to the leader.
        let supporters: Vec<_> = committee.authorities().take(supporter_count).collect();
        let boost_connections = committee
            .authorities()
            .map(|authority| {
                let parents = if supporters.contains(&authority) {
                    references_at_leader.clone()
                } else {
                    references_without_leader.clone()
                };
                (authority, parents)
            })
            .collect();
        let references_at_boost_round = build_dag_layer(boost_connections, &mut storage);
        let (supporting_boost, blaming_boost): (Vec<_>, Vec<_>) = references_at_boost_round
            .into_iter()
            .partition(|reference| supporters.contains(&reference.authority));

        // Decision round: exactly `supporter_count` votes, the rest blames.
        let decision_connections = committee
            .authorities()
            .map(|authority| {
                let parents = if supporters.contains(&authority) {
                    supporting_boost.clone()
                } else {
                    blaming_boost.clone()
                };
                (authority, parents)
            })
            .collect();
        let references_at_decision_round = build_dag_layer(decision_connections, &mut storage);

        // Anchor round: fully connected, so the anchor links every decision block.
        build_dag(
            committee,
            &mut storage,
            Some(references_at_decision_round),
            6,
        );
        let anchor = storage
            .block_reader()
            .get_blocks_at_authority_round(committee.authorities().next().unwrap(), 6)
            .into_iter()
            .next()
            .unwrap();

        (storage, anchor, leader)
    }

    /// Async Blue Bottle: 3 decision-round votes miss the strong quorum (5) but form
    /// a weak certificate (3) in the anchor's history, so the leader stays undecided
    /// directly and indirect-commits.
    #[test]
    fn blue_bottle_async_weak_certificate_indirect_commits() {
        let committee = committee(6);
        let (storage, anchor, leader) = blue_bottle_async_partial_support(&committee, 3);

        let committer = blue_bottle_async_committer(&committee, &storage);
        match committer.try_direct_decide(leader, 3, committer.wave) {
            LeaderStatus::Undecided(authority, round) => {
                assert_eq!(authority, leader);
                assert_eq!(round, 3);
            }
            other => panic!("expected Undecided, got {other:?}"),
        }
        match committer.decide_leader_from_anchor(&anchor, leader, 3, committer.wave) {
            LeaderStatus::IndirectCommit(block) => assert_eq!(block.author(), leader),
            other => panic!("expected IndirectCommit, got {other:?}"),
        }
    }

    /// Async Blue Bottle: 2 decision-round votes stay below the weak certificate
    /// quorum (3), so the anchor indirect-skips the leader.
    #[test]
    fn blue_bottle_async_below_weak_certificate_indirect_skips() {
        let committee = committee(6);
        let (storage, anchor, leader) = blue_bottle_async_partial_support(&committee, 2);

        let committer = blue_bottle_async_committer(&committee, &storage);
        match committer.try_direct_decide(leader, 3, committer.wave) {
            LeaderStatus::Undecided(authority, round) => {
                assert_eq!(authority, leader);
                assert_eq!(round, 3);
            }
            other => panic!("expected Undecided, got {other:?}"),
        }
        match committer.decide_leader_from_anchor(&anchor, leader, 3, committer.wave) {
            LeaderStatus::IndirectSkip(authority, round) => {
                assert_eq!(authority, leader);
                assert_eq!(round, 3);
            }
            other => panic!("expected IndirectSkip, got {other:?}"),
        }
    }

    /// `try_indirect_decide` returns `Undecided` when the anchor iterator is empty.
    #[test]
    fn try_indirect_decide_undecided_on_empty_anchors() {
        let committee = committee(4);
        let mut storage = Storage::new_for_test(&committee);
        build_dag(&committee, &mut storage, None, 3);
        let committer =
            BaseCommitter::new_for_test(&committee, storage.block_reader().clone(), 3, 0);

        let leader = committer.elect_leader(3).unwrap();
        match committer.try_indirect_decide(leader, 3, std::iter::empty(), committer.wave) {
            LeaderStatus::Undecided(authority, round) => {
                assert_eq!(authority, leader);
                assert_eq!(round, 3);
            }
            other => panic!("expected Undecided, got {other:?}"),
        }
    }

    /// `try_indirect_decide` short-circuits when an undecided anchor appears in the iterator.
    #[test]
    fn try_indirect_decide_breaks_on_undecided_anchor() {
        let committee = committee(4);
        let mut storage = Storage::new_for_test(&committee);
        build_dag(&committee, &mut storage, None, 3);
        let committer =
            BaseCommitter::new_for_test(&committee, storage.block_reader().clone(), 3, 0);

        let leader = committer.elect_leader(3).unwrap();
        let undecided_anchor = LeaderStatus::Undecided(Authority::from(0u64), 6);
        let anchors = [undecided_anchor];
        match committer.try_indirect_decide(leader, 3, anchors.iter(), committer.wave) {
            LeaderStatus::Undecided(authority, round) => {
                assert_eq!(authority, leader);
                assert_eq!(round, 3);
            }
            other => panic!("expected Undecided after undecided anchor, got {other:?}"),
        }
    }

    /// Steelhead-style anchor floor: a five-round slot at round 4 ignores
    /// committed anchors inside its own wave (rounds 5..=8) and is decided by
    /// the first anchor at its floor `r + wl = 9`.
    #[test]
    fn try_indirect_decide_respects_per_slot_anchor_floor() {
        let committee = committee(4);
        let mut storage = Storage::new_for_test(&committee);
        build_dag(&committee, &mut storage, None, 9);
        let committer =
            BaseCommitter::new_for_test(&committee, storage.block_reader().clone(), 5, 0);

        let wave = Wave::new(5, 4, false);
        // Round-robin: round 4 → authority 0.
        let leader = Authority::from(0u64);
        let anchor_block_at = |round| {
            storage
                .block_reader()
                .get_blocks_at_authority_round(Authority::from(1u64), round)
                .into_iter()
                .next()
                .unwrap()
        };

        for anchor_round in 5..=8 {
            let anchors = [LeaderStatus::DirectCommit(anchor_block_at(anchor_round))];
            match committer.try_indirect_decide(leader, 4, anchors.iter(), wave) {
                LeaderStatus::Undecided(authority, round) => {
                    assert_eq!(authority, leader);
                    assert_eq!(round, 4);
                }
                other => panic!("anchor at round {anchor_round} is below the floor, got {other:?}"),
            }
        }

        let anchors = [LeaderStatus::DirectCommit(anchor_block_at(9))];
        match committer.try_indirect_decide(leader, 4, anchors.iter(), wave) {
            LeaderStatus::IndirectCommit(block) => {
                assert_eq!(block.author(), leader);
                assert_eq!(block.round(), 4);
            }
            other => panic!("expected IndirectCommit from the floor anchor, got {other:?}"),
        }
    }
}
