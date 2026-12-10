// Copyright (c) Mysten Labs, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Nodes that crash during a run, and restart from their WAL.

use std::num::NonZeroUsize;

use consensus::protocol::ConsensusProtocol;
use dag::{authority::Authority, config::Design, events::Event};
use replica::result::{Outcome, RunResult};
use simulator::{NetworkTopology, SimulationConfig, SimulationRunner, config::Crash};

fn run(crashes: Vec<Crash>) -> RunResult<SimulationConfig> {
    let config = SimulationConfig {
        committee_size: 4,
        duration_secs: 12,
        record_events: true,
        crashes,
        ..Default::default()
    };
    SimulationRunner::new(config).run().unwrap()
}

/// The rounds of the blocks `node` built, with the times it built them.
fn built(result: &RunResult<SimulationConfig>, node: usize) -> Vec<(u64, u64)> {
    result
        .events
        .iter()
        .filter_map(|event| match event {
            Event::Built {
                node: n,
                block,
                time_ns,
                ..
            } if *n == Authority::from(node) => Some((block.round, *time_ns)),
            _ => None,
        })
        .collect()
}

#[test]
fn a_node_that_restarts_catches_up_and_builds_again() {
    let result = run(vec![Crash {
        node: 1,
        at_secs: 3.0,
        restart_after_secs: Some(2.0),
    }]);
    assert_eq!(result.outcome, Outcome::Pass);
    let blocks = built(&result, 1);
    let down = blocks
        .iter()
        .filter(|(_, t)| (3_000_000_000..5_000_000_000).contains(t))
        .count();
    assert_eq!(down, 0, "a crashed node builds nothing");
    let (last_round, _) = *blocks.last().expect("it built");
    let (others_last, _) = *built(&result, 0).last().expect("node 0 built");
    assert!(
        last_round + 3 >= others_last,
        "the restarted node reached round {last_round}, the others {others_last}"
    );
    // It recovered its commits from its WAL and committed the rest: as many as a node that
    // never crashed, to within the commits still in flight at the end.
    let commits: Vec<usize> = result
        .storages
        .iter()
        .map(|storage| storage.iter_commits().count())
        .collect();
    assert!(commits[1] + 3 >= commits[0], "commits {commits:?}");
}

#[test]
fn a_node_that_never_restarts_leaves_the_others_live() {
    let result = run(vec![Crash {
        node: 3,
        at_secs: 2.0,
        restart_after_secs: None,
    }]);
    assert_eq!(result.outcome, Outcome::Pass);
    let commits: Vec<usize> = result
        .storages
        .iter()
        .map(|storage| storage.iter_commits().count())
        .collect();
    // Three of four nodes are a quorum: the others keep committing, the crashed node stops.
    assert!(commits[0] > 2 * commits[3], "commits {commits:?}");
    assert!(
        commits[3] > 0,
        "the crashed node committed before it crashed"
    );
}

#[test]
fn crashes_outside_the_run_or_overlapping_are_rejected() {
    let config = |crashes| SimulationConfig {
        committee_size: 4,
        duration_secs: 10,
        crashes,
        ..Default::default()
    };
    let crash = |node, at_secs, restart_after_secs| Crash {
        node,
        at_secs,
        restart_after_secs,
    };
    assert!(
        config(vec![crash(4, 1.0, None)])
            .validate_crashes()
            .is_err()
    );
    assert!(
        config(vec![crash(0, 11.0, None)])
            .validate_crashes()
            .is_err()
    );
    assert!(
        config(vec![crash(0, 5.0, Some(6.0))])
            .validate_crashes()
            .is_err()
    );
    let overlapping = vec![crash(0, 1.0, Some(3.0)), crash(0, 2.0, None)];
    assert!(config(overlapping).validate_crashes().is_err());
    let sequential = vec![crash(0, 1.0, Some(1.0)), crash(0, 3.0, Some(1.0))];
    assert!(config(sequential).validate_crashes().is_ok());
}

#[test]
fn one_down_isolates_its_node_whatever_its_index() {
    let topology = NetworkTopology::OneDown(2);
    assert!(!topology.links(1, 2));
    assert!(!topology.links(2, 3));
    assert!(topology.links(1, 3));
}

#[test]
fn streaming_the_backlog_speeds_up_the_catch_up() {
    // The time from the restart until the restarted node builds at the round node 0 reached.
    let catch_up = |stream_backlog| {
        let mut config = SimulationConfig {
            committee_size: 4,
            duration_secs: 40,
            record_events: true,
            crashes: vec![Crash {
                node: 1,
                at_secs: 5.0,
                restart_after_secs: Some(25.0),
            }],
            ..Default::default()
        };
        config.replica_parameters.dag.sync.stream_backlog = stream_backlog;
        let result = SimulationRunner::new(config).run().unwrap();
        assert_eq!(result.outcome, Outcome::Pass);
        let up = 30_000_000_000;
        let others = built(&result, 0);
        built(&result, 1)
            .into_iter()
            .find(|&(round, t)| {
                let reached = others
                    .iter()
                    .filter(|&&(_, t0)| t0 <= t)
                    .map(|&(r, _)| r)
                    .max();
                t >= up && Some(round) >= reached
            })
            .map(|(_, t)| t - up)
    };
    // Stock streaming sends one batch of 10 blocks a round: after 25 s down, the node gains
    // about 7 rounds a second and is still behind at the end of the run.
    let stock = catch_up(false);
    let backlog = catch_up(true).expect("with the backlog streamed, the node catches up");
    assert!(
        stock.is_none_or(|stock| 2 * backlog < stock),
        "caught up {} ms after the restart with the backlog streamed, {stock:?} ns without",
        backlog / 1_000_000,
    );
}

#[test]
fn a_sparse_kpartial_node_restarts_from_its_wal() {
    for protocol in [
        ConsensusProtocol::Mysticeti {
            leader_count: NonZeroUsize::new(1).unwrap(),
        },
        ConsensusProtocol::BlueBottlePartiallySynchronous {
            leader_count: NonZeroUsize::new(1).unwrap(),
        },
    ] {
        let mut config = SimulationConfig {
            committee_size: 10,
            duration_secs: 20,
            record_events: true,
            crashes: vec![Crash {
                node: 1,
                at_secs: 5.0,
                restart_after_secs: Some(5.0),
            }],
            ..Default::default()
        };
        config.replica_parameters.consensus = protocol.clone();
        config.replica_parameters.dag.design = Design::Kpartial {
            depth: 1000,
            sparse: true,
            output: None,
        };
        config.replica_parameters.dag.sync.stream_backlog = true;
        let result = SimulationRunner::new(config).run().unwrap();
        assert_eq!(result.outcome, Outcome::Pass, "{protocol:?}");
        let blocks = built(&result, 1);
        let (last_round, _) = *blocks.last().expect("it built");
        let (others_last, _) = *built(&result, 0).last().expect("node 0 built");
        assert!(
            last_round + 3 >= others_last,
            "{protocol:?}: the restarted node reached round {last_round}, the others {others_last}"
        );
        let commits: Vec<usize> = result
            .storages
            .iter()
            .map(|storage| storage.iter_commits().count())
            .collect();
        assert!(
            commits[1] + 3 >= commits[0],
            "{protocol:?}: commits {commits:?}"
        );
    }
}
