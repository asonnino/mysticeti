// Copyright (c) Mysten Labs, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Nodes that crash during a run, and restart from their WAL.

use dag::{authority::Authority, events::Event};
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
