// Copyright (c) Mysten Labs, Inc.
// SPDX-License-Identifier: Apache-2.0

//! The rules of `SValid` that read the leader schedule, which `Core` checks on admission.

#[allow(dead_code)]
mod common;

use common::open_core;
use consensus::{committer::Committer, protocol::ConsensusProtocol};
use dag::{
    authority::Authority,
    block::{Block, BlockReference, RoundNumber},
    config::Design,
    consensus::DagConsensus,
    context::TokioCtx,
    data::Data,
    storage::Storage,
    test_util::committee,
};

const KPARTIAL: Design = Design::Kpartial {
    depth: 100,
    sparse: true,
    output: None,
};

#[test]
fn core_admits_sparse_blocks_only_on_leaders() {
    let committee = committee(4);
    let (mut core, _) = open_core::<TokioCtx>(Authority::new(3), &committee, None);
    core.set_design(KPARTIAL);
    // The same schedule as the core's.
    let protocol = ConsensusProtocol::default()
        .to_protocol(&committee)
        .unwrap();
    let storage = Storage::ephemeral(
        Authority::new(0),
        dag::metrics::Metrics::new_for_test(4),
        &committee,
    )
    .0;
    let schedule = Committer::new(committee.clone(), storage.block_reader().clone(), protocol);
    let leaders =
        |round: RoundNumber| -> Vec<Authority> { schedule.get_leaders(round).unwrap().collect() };
    let r = |authority: u64, round| BlockReference::new_test(authority, round);
    // The default schedule at n = 4: two leaders a round.
    let ids = |round| {
        leaders(round)
            .iter()
            .map(|a| a.as_u64())
            .collect::<Vec<_>>()
    };
    assert_eq!((ids(1), ids(2)), (vec![1, 2], vec![2, 3]));

    // Round 1: dense blocks of every author, on the genesis blocks.
    let round_one: Vec<_> = (0..4)
        .map(|a| {
            let mut includes = vec![r(a, 0)];
            includes.extend((0..4).filter(|&b| b != a).map(|b| r(b, 0)));
            Data::new(Block::new_for_test(Authority::new(a), 1, includes))
        })
        .collect();
    assert_eq!(core.add_blocks(round_one).len(), 4);

    let sparse = |author: u64, on: u64| {
        Data::new(Block::new_for_test(
            Authority::new(author),
            2,
            vec![r(author, 1), r(on, 1)],
        ))
    };
    // Sparse on a block of 3, which does not lead round 1: rejected.
    assert!(core.add_blocks(vec![sparse(0, 3)]).is_empty());
    // Sparse by 2, which leads round 2: rejected.
    assert!(core.add_blocks(vec![sparse(2, 1)]).is_empty());
    // Dense, with a claim for the block of 3 at round 1, which does not lead it: rejected.
    let dense = |claims| {
        Data::new(
            Block::new_for_test(
                Authority::new(0),
                2,
                vec![r(0, 1), r(1, 1), r(2, 1), r(3, 1)],
            )
            .with_claims(claims),
        )
    };
    assert!(core.add_blocks(vec![dense(vec![r(3, 1)])]).is_empty());
    // Sparse by 0 on the leader 1: admitted.
    assert_eq!(core.add_blocks(vec![sparse(0, 1)]).len(), 1);
    // A dense block of 1 claiming the leader 2 waits for votes for it from a quorum; the
    // claimer's own and those of 2 and 3, dense at round 2, make three.
    let claiming = Data::new(
        Block::new_for_test(
            Authority::new(1),
            2,
            vec![r(1, 1), r(0, 1), r(2, 1), r(3, 1)],
        )
        .with_claims(vec![r(2, 1)]),
    );
    assert!(core.add_blocks(vec![claiming]).is_empty());
    let voter = |a: u64| {
        let mut includes = vec![r(a, 1)];
        includes.extend((0..4).filter(|&b| b != a).map(|b| r(b, 1)));
        Data::new(Block::new_for_test(Authority::new(a), 2, includes))
    };
    assert_eq!(core.add_blocks(vec![voter(2), voter(3)]).len(), 3);
}

#[test]
fn the_builder_builds_sparse_on_the_leaders_and_claims_what_has_quorum_votes() {
    let committee = committee(4);
    // Authority 0 leads neither round 1 nor round 2 (leaders 1 and 2, then 2 and 3).
    let (mut core, _) = open_core::<TokioCtx>(Authority::new(0), &committee, None);
    core.set_design(KPARTIAL);
    let r = |authority: u64, round| BlockReference::new_test(authority, round);
    let others = |round: RoundNumber, includes: &dyn Fn(u64) -> Vec<BlockReference>| {
        (1..4)
            .map(|a| Data::new(Block::new_for_test(Authority::new(a), round, includes(a))))
            .collect::<Vec<_>>()
    };

    let own_one = core.try_new_block().expect("a block on genesis");
    assert_eq!(own_one.round(), 1);
    assert_eq!(own_one.includes().len(), 4, "on genesis, dense");
    core.add_blocks(others(1, &|a| {
        let mut includes = vec![r(a, 0)];
        includes.extend((0..4).filter(|&b| b != a).map(|b| r(b, 0)));
        includes
    }));

    // Holding the leaders of round 1, it builds sparse on them.
    let own_two = core.try_new_block().expect("a block of round 2");
    let referenced: Vec<_> = own_two
        .includes()
        .iter()
        .map(|i| (i.authority.as_u64(), i.round))
        .collect();
    assert_eq!(referenced, vec![(0, 1), (1, 1), (2, 1)]);
    assert!(own_two.claims().is_empty());

    // Round 2 by the others, dense, each voting for both leaders of round 1.
    core.add_blocks(others(2, &|a| {
        let mut includes = vec![r(a, 1)];
        includes.extend((0..4).filter(|&b| b != a).map(|b| {
            if b == 0 {
                *own_one.reference()
            } else {
                r(b, 1)
            }
        }));
        includes
    }));
    // Round 3, which 0 leads (with 3): a leader's block is dense. It claims the leaders of
    // round 1, each voted for by a quorum of round 2.
    let own_three = core.try_new_block().expect("a block of round 3");
    let claimed: Vec<_> = own_three
        .claims()
        .iter()
        .map(|c| (c.authority.as_u64(), c.round))
        .collect();
    assert_eq!(claimed, vec![(1, 1), (2, 1)]);
    // Every author it holds at round 2.
    let referenced: Vec<_> = own_three
        .includes()
        .iter()
        .map(|i| (i.authority.as_u64(), i.round))
        .collect();
    assert_eq!(referenced, vec![(0, 2), (1, 2), (2, 2), (3, 2)]);
}
