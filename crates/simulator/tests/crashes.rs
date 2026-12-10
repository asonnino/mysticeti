// Copyright (c) Mysten Labs, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Nodes that crash during a run, and restart from their WAL.

mod common;

use common::{SPARSE, both_rules, commits};
use dag::{
    authority::Authority,
    config::{PullParameters, SyncParameters},
    events::Event,
};
use replica::result::{Outcome, RunResult};
use simulator::{
    LatencyModel, NetworkTopology, SimulationConfig, SimulationRunner, UplinkConfig, config::Crash,
    latency::UniformLatency,
};

/// A run of `n` nodes for `secs` seconds with `crashes`, recording events.
fn config(n: usize, secs: u64, crashes: Vec<Crash>) -> SimulationConfig {
    SimulationConfig {
        committee_size: n,
        duration_secs: secs,
        record_events: true,
        crashes,
        ..Default::default()
    }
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

/// The time from `restart_ns` until node 1 builds at the round node 0 had reached.
fn catch_up_ns(result: &RunResult<SimulationConfig>, restart_ns: u64) -> Option<u64> {
    let others = built(result, 0);
    built(result, 1)
        .into_iter()
        .find(|&(round, t)| {
            let reached = others
                .iter()
                .filter(|&&(_, t0)| t0 <= t)
                .map(|&(r, _)| r)
                .max();
            t >= restart_ns && Some(round) >= reached
        })
        .map(|(_, t)| t - restart_ns)
}

/// `node` ends within three rounds and three commits of node 0.
fn assert_rejoined(result: &RunResult<SimulationConfig>, node: usize, label: &str) {
    let (last_round, _) = *built(result, node).last().expect("it built");
    let (others_last, _) = *built(result, 0).last().expect("node 0 built");
    assert!(
        last_round + 3 >= others_last,
        "{label}: the restarted node reached round {last_round}, the others {others_last}"
    );
    let commits = commits(result);
    assert!(
        commits[node] + 3 >= commits[0],
        "{label}: commits {commits:?}"
    );
}

#[test]
fn a_node_that_restarts_catches_up_and_builds_again() {
    let config = config(
        4,
        12,
        vec![Crash {
            node: 1,
            at_secs: 3.0,
            restart_after_secs: Some(2.0),
        }],
    );
    let result = SimulationRunner::new(config).run().unwrap();
    assert_eq!(result.outcome, Outcome::Pass);
    let down = built(&result, 1)
        .iter()
        .filter(|(_, t)| (3_000_000_000..5_000_000_000).contains(t))
        .count();
    assert_eq!(down, 0, "a crashed node builds nothing");
    // It recovered its commits from its WAL and committed the rest: as many as a node that
    // never crashed, to within the commits still in flight at the end.
    assert_rejoined(&result, 1, "stock");
}

#[test]
fn a_node_that_never_restarts_leaves_the_others_live() {
    let config = config(
        4,
        12,
        vec![Crash {
            node: 3,
            at_secs: 2.0,
            restart_after_secs: None,
        }],
    );
    let result = SimulationRunner::new(config).run().unwrap();
    assert_eq!(result.outcome, Outcome::Pass);
    let commits = commits(&result);
    // Three of four nodes are a quorum: the others keep committing, the crashed node stops.
    assert!(commits[0] > 2 * commits[3], "commits {commits:?}");
    assert!(
        commits[3] > 0,
        "the crashed node committed before it crashed"
    );
}

#[test]
fn crashes_outside_the_run_or_overlapping_are_rejected() {
    let config = |crashes| config(4, 10, crashes);
    let crash = |node, at_secs, restart_after_secs| Crash {
        node,
        at_secs,
        restart_after_secs,
    };
    assert!(config(vec![crash(4, 1.0, None)]).validate().is_err());
    assert!(config(vec![crash(0, 11.0, None)]).validate().is_err());
    assert!(config(vec![crash(0, 5.0, Some(6.0))]).validate().is_err());
    let overlapping = vec![crash(0, 1.0, Some(3.0)), crash(0, 2.0, None)];
    assert!(config(overlapping).validate().is_err());
    let sequential = vec![crash(0, 1.0, Some(1.0)), crash(0, 3.0, Some(1.0))];
    assert!(config(sequential).validate().is_ok());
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
        let mut config = config(
            4,
            40,
            vec![Crash {
                node: 1,
                at_secs: 5.0,
                restart_after_secs: Some(25.0),
            }],
        );
        config.replica_parameters.dag.sync.stream_backlog = stream_backlog;
        let result = SimulationRunner::new(config).run().unwrap();
        assert_eq!(result.outcome, Outcome::Pass);
        catch_up_ns(&result, 30_000_000_000)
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
    for protocol in both_rules() {
        let mut config = config(
            10,
            20,
            vec![Crash {
                node: 1,
                at_secs: 5.0,
                restart_after_secs: Some(5.0),
            }],
        );
        config.replica_parameters.consensus = protocol.clone();
        config.replica_parameters.dag.design = SPARSE;
        config.replica_parameters.dag.sync.stream_backlog = true;
        let result = SimulationRunner::new(config).run().unwrap();
        assert_eq!(result.outcome, Outcome::Pass, "{protocol:?}");
        assert_rejoined(&result, 1, &format!("{protocol:?}"));
    }
}

#[test]
fn a_slow_downlink_delays_a_rejoining_node() {
    let catch_up = |downlink_mbps: Option<f64>| {
        let mut config = config(
            4,
            30,
            vec![Crash {
                node: 1,
                at_secs: 2.0,
                restart_after_secs: Some(20.0),
            }],
        );
        config.downlink = downlink_mbps.map(UplinkConfig::new);
        config.replica_parameters.dag.sync.stream_backlog = true;
        let result = SimulationRunner::new(config).run().unwrap();
        assert_eq!(result.outcome, Outcome::Pass);
        catch_up_ns(&result, 22_000_000_000).expect("the node catches up")
    };
    // Twenty seconds of history from three peers: at once into an unlimited downlink, at
    // 2 Mb/s only as fast as it carries them.
    let unlimited = catch_up(None);
    let slow = catch_up(Some(2.0));
    assert!(
        slow > 2 * unlimited,
        "caught up {} ms after the restart at 2 Mb/s, {} ms unlimited",
        slow / 1_000_000,
        unlimited / 1_000_000
    );
}

/// Paced at 50 ms over links of 1 to 3 ms, the nodes build a block every 50 ms at the frontier,
/// and a node that restarts 80 rounds behind builds its way up at once.
#[test]
fn pacing_slows_the_frontier_but_not_a_restarted_node() {
    let mut config = config(
        4,
        12,
        vec![Crash {
            node: 1,
            at_secs: 3.0,
            restart_after_secs: Some(4.0),
        }],
    );
    config.latency = LatencyModel::Uniform(UniformLatency { range_ms: 1..3 });
    let dag = &mut config.replica_parameters.dag;
    dag.pace_ms = Some(50);
    dag.sync = SyncParameters {
        stream_backlog: true,
        resubscribe_ms: Some(1000),
        pull: Some(PullParameters {
            timer_ms: 100,
            ..Default::default()
        }),
        ..Default::default()
    };
    let result = SimulationRunner::new(config).run().unwrap();
    assert_eq!(result.outcome, Outcome::Pass);
    let node0 = built(&result, 0);
    let (last, _) = *node0.last().unwrap();
    assert!(
        (200..=241).contains(&last),
        "node 0 reached round {last} in 12 s"
    );
    let gaps = node0.windows(2).map(|w| w[1].1 - w[0].1);
    assert!(
        gaps.clone().all(|gap| gap >= 50_000_000),
        "{:?}",
        gaps.collect::<Vec<_>>()
    );
    let restart_ns = 7_000_000_000;
    let catch_up = catch_up_ns(&result, restart_ns).expect("node 1 catches up");
    let rebuilt = built(&result, 1)
        .iter()
        .filter(|(_, t)| (restart_ns..restart_ns + catch_up).contains(t))
        .count();
    assert!(rebuilt > 50, "node 1 built {rebuilt} blocks catching up");
    assert!(catch_up < 100_000_000, "node 1 caught up in {catch_up} ns");
}
