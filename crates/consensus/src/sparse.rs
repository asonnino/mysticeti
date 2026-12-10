// Copyright (c) Mysten Labs, Inc.
// SPDX-License-Identifier: Apache-2.0

//! The commit rule on a K-partial DAG (`lean-dag`, `docs/kpartial-sparse.md` §4–§5, `sRule` read
//! on what a node holds, `NodeDecided`). A vote is a reference one round above; the certificates
//! of a leader block are its votes one round above (two-round row) or its claimers two rounds
//! above (three-round row). The indirect rule links a candidate by certificates in the available
//! sub-DAG below the anchor, read on the blocks the node holds (`AvailIn`), once that sub-DAG is
//! fetched down to the round of the certificates (`FetchedIn`); otherwise the slot stays
//! undecided. The available sub-DAG is `dag::kpartial::available`.

use dag::{
    authority::Authority,
    block::Block,
    block::{BlockReference, RoundNumber},
    committee::{Stake, StakeAggregator},
    consensus::{IndirectCommitPath, LeaderStatus},
    data::Data,
};

use crate::base::BaseCommitter;

impl BaseCommitter {
    /// The round of the certificates of a leader block of `leader_round`.
    fn certificate_round(&self, leader_round: RoundNumber) -> RoundNumber {
        if self.wave.merged_certificates() {
            leader_round + 1
        } else {
            leader_round + 2
        }
    }

    /// Whether `block` certifies `leader_block` at `leader_round`: a vote one round above it
    /// (two-round row), or a claim for it two rounds above it (three-round row).
    pub(crate) fn sparse_certifies(&self, block: &Block, leader_block: &BlockReference) -> bool {
        if self.wave.merged_certificates() {
            block.round() == leader_block.round + 1 && block.includes().contains(leader_block)
        } else {
            block.round() == leader_block.round + 2 && block.claims().contains(leader_block)
        }
    }

    /// Decide the slot of `leader` at `leader_round` from the committed `anchor` by the link of
    /// the K-partial rule (`NodeDecided.indirectCommit`, `indirectSkip`): commit the least
    /// candidate certified by `anchor_link_size` authors in the available sub-DAG below the
    /// anchor, skip when none is, and stay undecided until that sub-DAG is fetched down to the
    /// round of the certificates.
    pub(crate) fn sparse_decide_from_anchor(
        &self,
        anchor: &Data<Block>,
        leader: Authority,
        leader_round: RoundNumber,
        depth: u64,
        validity: Stake,
    ) -> LeaderStatus {
        let key = (*anchor.reference(), leader, leader_round);
        if let Some(decided) = self.sparse_decided.borrow().get(&key) {
            return decided.clone();
        }
        let rho = self.certificate_round(leader_round);
        let Some(avail) = dag::kpartial::available(
            &self.block_reader,
            &self.committee,
            anchor,
            rho,
            depth,
            validity,
        ) else {
            return LeaderStatus::Undecided(leader, leader_round);
        };
        let mut candidates = self
            .block_reader
            .get_blocks_at_authority_round(leader, leader_round);
        candidates.sort_by_key(|block| *block.reference());
        let certificates: Vec<_> = avail
            .iter()
            .filter(|reference| reference.round == rho)
            .filter_map(|reference| self.block_reader.get_block(*reference))
            .collect();
        for candidate in candidates {
            let mut link = StakeAggregator::new(self.anchor_link_size);
            if certificates.iter().any(|certificate| {
                self.sparse_certifies(certificate, candidate.reference())
                    && link.add(certificate.author(), &self.committee)
            }) {
                let status =
                    LeaderStatus::IndirectCommit(candidate, IndirectCommitPath::Certificate);
                self.sparse_decided.borrow_mut().insert(key, status.clone());
                return status;
            }
        }
        // Decided on what the node holds, the slot stays decided (`Node.Sound`).
        let status = LeaderStatus::IndirectSkip(leader, leader_round);
        self.sparse_decided.borrow_mut().insert(key, status.clone());
        status
    }
}

#[cfg(test)]
mod tests {
    use dag::{
        authority::Authority,
        block::{Block, BlockReference, RoundNumber},
        consensus::LeaderStatus,
        data::Data,
        storage::Storage,
        test_util::{build_dag, committee},
    };

    use crate::base::BaseCommitter;

    /// Four authors, stake 1 each: a quorum is 3, `f + 1` is 2.
    const VALIDITY: u64 = 2;

    /// Dense rounds `from..=to` on `below`, each block claiming the leader block of `claim`
    /// rounds below it when that block is in `claimed`.
    fn dense(
        storage: &mut Storage,
        mut below: Vec<BlockReference>,
        rounds: std::ops::RangeInclusive<RoundNumber>,
        claimed: &[BlockReference],
    ) -> Vec<BlockReference> {
        for round in rounds {
            let mut references = Vec::new();
            for author in 0..4u64 {
                let claims: Vec<_> = claimed
                    .iter()
                    .filter(|c| c.round + 2 == round)
                    .copied()
                    .collect();
                let block = Block::new_for_test(Authority::new(author), round, below.clone())
                    .with_claims(claims);
                let block = Data::new(block);
                references.push(*block.reference());
                dag::test_util::insert_block(storage, block);
            }
            below = references;
        }
        below
    }

    fn block_at(storage: &Storage, author: u64, round: RoundNumber) -> Data<Block> {
        storage
            .block_reader()
            .get_blocks_at_authority_round(Authority::new(author), round)
            .into_iter()
            .next()
            .expect("held")
    }

    #[test]
    fn the_two_round_row_links_votes_in_the_available_sub_dag() {
        let committee = committee(4);
        let mut storage = Storage::new_for_test(&committee);
        build_dag(&committee, &mut storage, None, 6);
        let committer =
            BaseCommitter::new_for_test(&committee, storage.block_reader().clone(), 2, 0);
        // The leader of round 3 is 3 (round robin); the anchor is a block of round 5.
        let anchor = block_at(&storage, 1, 5);
        let leader = block_at(&storage, 3, 3);
        for depth in [2, 6] {
            match committer.sparse_decide_from_anchor(
                &anchor,
                Authority::new(3),
                3,
                depth,
                VALIDITY,
            ) {
                LeaderStatus::IndirectCommit(block, _) => {
                    assert_eq!(block.reference(), leader.reference())
                }
                other => panic!("depth {depth}: {other:?}"),
            }
        }
    }

    #[test]
    fn the_three_round_row_links_claims_and_skips_without_them() {
        let committee = committee(4);
        let mut storage = Storage::new_for_test(&committee);
        let three = build_dag(&committee, &mut storage, None, 3);
        let leader = *block_at(&storage, 3, 3).reference();
        // Rounds 4 to 7, with the blocks of round 5 claiming the leader of round 3.
        dense(&mut storage, three, 4..=7, &[leader]);
        let committer =
            BaseCommitter::new_for_test(&committee, storage.block_reader().clone(), 3, 0);
        let anchor = block_at(&storage, 2, 6);
        match committer.sparse_decide_from_anchor(&anchor, Authority::new(3), 3, 6, VALIDITY) {
            LeaderStatus::IndirectCommit(block, _) => assert_eq!(*block.reference(), leader),
            other => panic!("{other:?}"),
        }
        // No claims: no certificate in the sub-DAG, a skip.
        let mut bare = Storage::new_for_test(&committee);
        let three = build_dag(&committee, &mut bare, None, 3);
        dense(&mut bare, three, 4..=7, &[]);
        let committer = BaseCommitter::new_for_test(&committee, bare.block_reader().clone(), 3, 0);
        let anchor = block_at(&bare, 2, 6);
        assert!(matches!(
            committer.sparse_decide_from_anchor(&anchor, Authority::new(3), 3, 6, VALIDITY),
            LeaderStatus::IndirectSkip(..)
        ));
    }

    #[test]
    fn a_slot_stays_undecided_until_the_anchor_window_is_held() {
        let committee = committee(4);
        let mut storage = Storage::new_for_test(&committee);
        let three = build_dag(&committee, &mut storage, None, 3);
        // Round 4 references a block of round 3 the node does not hold.
        let mut hole = three.clone();
        hole[0].digest = dag::crypto::BlockDigest::from([9; dag::crypto::BLOCK_DIGEST_SIZE]);
        dense(&mut storage, hole, 4..=5, &[]);
        let committer =
            BaseCommitter::new_for_test(&committee, storage.block_reader().clone(), 2, 0);
        let anchor = block_at(&storage, 1, 5);
        // At depth 2 the anchor's window (rounds 3 to 5) holds the hole. (A window reaching
        // genesis is read without the check: K-partial admission there admits a block only
        // after its references, so an admitted anchor holds its history.)
        assert!(matches!(
            committer.sparse_decide_from_anchor(&anchor, Authority::new(3), 3, 2, VALIDITY),
            LeaderStatus::Undecided(..)
        ));
    }

    #[test]
    fn views_with_history_withheld_below_depth_k_decide_alike() {
        let committee = committee(4);
        // The leader block of each round, claimed two rounds above it.
        let leaders = |storage: &Storage, to: RoundNumber| -> Vec<BlockReference> {
            (1..=to)
                .filter_map(|r| {
                    storage
                        .block_reader()
                        .get_blocks_at_authority_round(Authority::new(r % 4), r)
                        .first()
                        .map(|b| *b.reference())
                })
                .collect()
        };
        // The whole DAG, rounds 1 to 12, each block claiming the leader two rounds below.
        let mut full = Storage::new_for_test(&committee);
        let mut below = build_dag(&committee, &mut full, None, 0);
        for round in 1..=12u64 {
            let claimed = leaders(&full, round.saturating_sub(2));
            below = dense(&mut full, below, round..=round, &claimed);
        }
        // Another view: the same blocks from round 4 up, rounds 1 to 3 withheld.
        let mut partial = Storage::new_for_test(&committee);
        let _ = build_dag(&committee, &mut partial, None, 0);
        for round in 4..=12 {
            for block in full.block_reader().get_blocks_by_round(round) {
                dag::test_util::insert_block(&mut partial, block);
            }
        }
        let depth = 3;
        let views = [&full, &partial];
        let committers: Vec<_> = views
            .iter()
            .map(|view| BaseCommitter::new_for_test(&committee, view.block_reader().clone(), 3, 0))
            .collect();
        let mut both = 0;
        let mut lacking = 0;
        for leader_round in 4..=8 {
            let leader = Authority::new(leader_round % 4);
            for anchor_round in leader_round + 3..=12 {
                let anchor = block_at(&full, anchor_round % 4, anchor_round);
                let decided: Vec<_> = committers
                    .iter()
                    .map(|c| {
                        c.sparse_decide_from_anchor(&anchor, leader, leader_round, depth, VALIDITY)
                    })
                    .collect();
                assert!(decided[0].is_decided(), "the full view decides every slot");
                if decided[1].is_decided() {
                    assert_eq!(
                        decided[0], decided[1],
                        "slot {leader_round}, anchor {anchor_round}"
                    );
                    both += 1;
                } else {
                    lacking += 1;
                }
            }
        }
        // Slots far enough above the withheld rounds are decided by both views; the partial view
        // waits where the sub-DAG below the anchor reaches them.
        assert!(
            both > 0 && lacking > 0,
            "{both} decided by both, {lacking} by the full view only"
        );
    }
}
