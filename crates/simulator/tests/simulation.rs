// Copyright (c) Mysten Labs, Inc.
// SPDX-License-Identifier: Apache-2.0

use std::{
    collections::HashMap,
    num::{NonZeroU64, NonZeroUsize},
    ops::Range,
    path::PathBuf,
};

use consensus::protocol::ConsensusProtocol;
use dag::authority::Authority;
use dag::config::{AdaptivePull, BuildRule, Design, ImportExport, PullParameters, SyncParameters};
use dag::events::Event;
use dag::metrics::{BlockKind, MessageKind, MetricsSnapshot};
use dag::test_util::committee;
use indoc::indoc;
use replica::config::ReplicaParameters;
use replica::result::Outcome;
use simulator::{
    Bursts, DelayStep, ExponentialJitter, Geography, LatencyModel, LossConfig, NetworkTopology,
    NodeLoss, SimulatedNetwork, SimulationConfig, SimulationMode, SimulationRunner, UniformLatency,
    UplinkConfig, config::Crash,
};

#[test]
fn full_mesh() {
    let config = SimulationConfig::default();
    let runner = SimulationRunner::new(config);
    let results = runner.run().unwrap();

    assert_ne!(results.outcome, Outcome::Diverged);
    assert!(!results.metrics.is_empty());
    // The default protocol (Mysticeti) has no fast path: every direct commit is slow.
    let slow_commits = results.metrics.iter().map(|m| m.slow_commits()).max();
    let fast_commits = results.metrics.iter().map(|m| m.fast_commits()).max();
    assert!(slow_commits.unwrap_or(0) > 0);
    assert_eq!(fast_commits, Some(0));
    // Every committed leader is observed once on the block latency histogram.
    for metrics in &results.metrics {
        let (sum, count) = metrics
            .block_latency_sum_and_count(BlockKind::Leader)
            .unwrap();
        assert_eq!(count, metrics.total_committed_leaders());
        assert!(sum > 0.0);
    }
}

#[test]
fn one_down() {
    let config = SimulationConfig {
        topology: NetworkTopology::OneDown(0),
        duration_secs: 40,
        ..Default::default()
    };
    let runner = SimulationRunner::new(config);
    let results = runner.run().unwrap();

    assert_ne!(results.outcome, Outcome::Diverged);
}

#[test]
fn config_yaml_round_trip() {
    let config = SimulationConfig {
        committee_size: 7,
        latency: LatencyModel::Uniform(UniformLatency { range_ms: 10..200 }),
        topology: NetworkTopology::Star(0),
        duration_secs: 30,
        rng_seed: 42,
        equivocating_leaders: vec![2, 5],
        jitter: Some(ExponentialJitter {
            mean_ms: 75,
            cap_ms: 400,
        }),
        ..Default::default()
    };

    let yaml = serde_yaml::to_string(&config).unwrap();
    let restored: SimulationConfig = serde_yaml::from_str(&yaml).unwrap();

    assert_eq!(restored.committee_size, 7);
    assert_eq!(restored.latency, config.latency);
    assert_eq!(restored.duration_secs, 30);
    assert_eq!(restored.rng_seed, 42);
    assert!(matches!(restored.topology, NetworkTopology::Star(0)));
    assert_eq!(restored.equivocating_leaders, vec![2, 5]);
    assert_eq!(restored.jitter, config.jitter);
}

#[test]
fn sampling_snapshots_without_changing_the_run() {
    let run = |sample_interval_secs| {
        let config = SimulationConfig {
            sample_interval_secs,
            ..Default::default()
        };
        SimulationRunner::new(config).run().unwrap()
    };
    let unsampled = run(None);
    assert!(unsampled.samples.is_empty());
    let unsampled = &unsampled.storages[0];
    assert!(unsampled.iter_commits().count() > 0);

    // A 20 s run: 5 s divides it, so the last interval ties with the end of the run.
    for interval in [1, 5, 7] {
        let sampled = run(NonZeroU64::new(interval));
        let times: Vec<_> = sampled
            .samples
            .iter()
            .map(|sample| sample.time.as_secs())
            .collect();
        let mut expected: Vec<_> = (interval..20).step_by(interval as usize).collect();
        expected.push(20);
        assert_eq!(times, expected);
        assert!(
            sampled
                .samples
                .iter()
                .all(|sample| sample.metrics.len() == 10)
        );

        // Same commits: equal counts, and the two streams agree on their shared prefix.
        let sampled = &sampled.storages[0];
        assert_eq!(
            sampled.iter_commits().count(),
            unsampled.iter_commits().count(),
            "interval {interval}"
        );
        let streams = [sampled.iter_commits(), unsampled.iter_commits()];
        assert_eq!(Outcome::from(streams.into_iter()), Outcome::Pass);
    }
}

#[test]
fn recording_events_without_changing_the_run() {
    let run = |record_events| {
        let config = SimulationConfig {
            duration_secs: 5,
            record_events,
            ..Default::default()
        };
        SimulationRunner::new(config).run().unwrap()
    };
    let plain = run(false);
    assert!(plain.events.is_empty());
    let recorded = run(true);
    let commits = |result: &replica::result::RunResult<SimulationConfig>| -> Vec<usize> {
        result
            .storages
            .iter()
            .map(|storage| storage.iter_commits().count())
            .collect()
    };
    assert_eq!(commits(&recorded), commits(&plain));

    let built: std::collections::HashSet<_> = recorded
        .events
        .iter()
        .filter_map(|event| match event {
            Event::Built { block, .. } => Some(block.clone()),
            _ => None,
        })
        .collect();
    for (node, committed) in commits(&recorded).into_iter().enumerate() {
        let node = Authority::from(node);
        let mine = || {
            recorded.events.iter().filter(move |event| match event {
                Event::Built { node: n, .. }
                | Event::Admitted { node: n, .. }
                | Event::Held { node: n, .. }
                | Event::Excluded { node: n, .. }
                | Event::Output { node: n, .. }
                | Event::Decided { node: n, .. } => *n == node,
            })
        };
        // Every slot committed is decided once, and its block was built.
        let decided_commits: Vec<_> = mine()
            .filter_map(|event| match event {
                Event::Decided { block, .. } => block.clone(),
                _ => None,
            })
            .collect();
        assert_eq!(decided_commits.len(), committed, "node {node}");
        assert!(decided_commits.iter().all(|block| built.contains(block)));
        // The node admits blocks of other authors, each only once.
        let admitted: Vec<_> = mine()
            .filter_map(|event| match event {
                Event::Admitted { block, .. } if block.author != node => Some(block.clone()),
                _ => None,
            })
            .collect();
        assert!(!admitted.is_empty(), "node {node}");
        let distinct: std::collections::HashSet<_> = admitted.iter().collect();
        assert_eq!(distinct.len(), admitted.len(), "node {node}");
    }
}

#[test]
fn a_slow_uplink_slows_the_rounds() {
    let commits = |uplink| {
        let config = SimulationConfig {
            duration_secs: 5,
            uplink,
            ..Default::default()
        };
        let result = SimulationRunner::new(config).run().unwrap();
        assert_eq!(result.outcome, Outcome::Pass);
        result.storages[0].iter_commits().count()
    };
    let unlimited = commits(None);
    let fast = commits(Some(UplinkConfig::new(1000.0)));
    let slow = commits(Some(UplinkConfig::new(1.0)));
    // At 1 Gb/s a block of a few hundred bytes leaves in microseconds; at 1 Mb/s, sending it to
    // nine peers takes tens of milliseconds a round.
    assert!(
        fast + 2 >= unlimited,
        "{fast} commits at 1 Gb/s, {unlimited} unlimited"
    );
    assert!(slow < fast, "{slow} commits at 1 Mb/s, {fast} at 1 Gb/s");
}

#[test]
fn latency_histograms_have_10ms_buckets() {
    let result = SimulationRunner::new(SimulationConfig::default())
        .run()
        .unwrap();
    let text = result.metrics[0].to_prometheus_text();
    for bound in ["0.01", "0.29", "1", "30"] {
        assert!(
            text.contains(&format!("latency_s_bucket{{le=\"{bound}\"}}")),
            "missing bucket {bound}"
        );
    }
}

#[test]
fn jitter_slows_commits() {
    let committed_leaders = |jitter| {
        let config = SimulationConfig {
            jitter,
            ..Default::default()
        };
        let result = SimulationRunner::new(config).run().unwrap();
        assert_eq!(result.outcome, Outcome::Pass);
        result
            .metrics
            .iter()
            .map(MetricsSnapshot::total_committed_leaders)
            .max()
            .unwrap()
    };
    let jitter = ExponentialJitter {
        mean_ms: 75,
        cap_ms: 400,
    };
    assert!(committed_leaders(Some(jitter)) < committed_leaders(None));
}

#[test]
fn inverted_latency_range_is_rejected() {
    let range_ms = Range {
        start: 200,
        end: 100,
    };
    let config = SimulationConfig {
        latency: LatencyModel::Uniform(UniformLatency { range_ms }),
        ..Default::default()
    };
    let error = SimulationRunner::new(config).run().err().unwrap();
    assert_eq!(error.kind(), std::io::ErrorKind::InvalidInput);
}

#[test]
#[should_panic(expected = "invalid latency model")]
fn network_rejects_an_invalid_latency_model() {
    let range_ms = Range {
        start: 200,
        end: 100,
    };
    let latency = LatencyModel::Uniform(UniformLatency { range_ms });
    SimulatedNetwork::new(&committee(4), latency);
}

#[test]
fn geography_yaml_round_trip() {
    let config = SimulationConfig {
        latency: LatencyModel::Geographic(Geography::new_for_test()),
        ..Default::default()
    };

    let yaml = serde_yaml::to_string(&config).unwrap();
    let restored: SimulationConfig = serde_yaml::from_str(&yaml).unwrap();
    let from_mode = serde_yaml::from_str::<SimulationMode>(&yaml)
        .unwrap()
        .into_configs();

    assert_eq!(restored.latency, config.latency);
    assert_eq!(from_mode[0].latency, config.latency);
}

#[test]
fn latency_parses_from_yaml() {
    let yaml = indoc! {"
        latency:
            geographic:
                regions: [near, far]
                rtt_ms:
                    near: {far: 200}
    "};
    let config: SimulationConfig = serde_yaml::from_str(yaml).unwrap();
    let LatencyModel::Geographic(geography) = config.latency else {
        panic!("expected a geographic latency model");
    };
    assert_eq!(geography.round_trip_ms("far", "near"), Some(200.0));
    assert_eq!(geography.extra_ms, 0.0..1.0);

    let config: SimulationConfig = serde_yaml::from_str("committee_size: 4").unwrap();
    assert_eq!(config.latency, LatencyModel::default());
}

#[test]
fn geography_example_is_valid() {
    // Loaded and validated only: fifty replicas are too slow to simulate in a debug build.
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("examples/geography.yaml");
    let config = SimulationMode::load(&path)
        .unwrap()
        .into_configs()
        .remove(0);

    config.latency.validate().unwrap();
    let LatencyModel::Geographic(geography) = config.latency else {
        panic!("expected a geographic latency model");
    };
    let tokyo = (0..config.committee_size)
        .filter(|authority| geography.region_of(*authority) == Some("ap-northeast-1"))
        .count();
    assert_eq!(tokyo, 8);
    assert_eq!(
        geography.round_trip_ms("ap-northeast-1", "eu-central-1"),
        Some(238.3)
    );
}

#[test]
fn every_example_is_valid() {
    let examples = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("examples");
    for entry in std::fs::read_dir(examples).unwrap() {
        let path = entry.unwrap().path();
        let configs = SimulationMode::load(&path).unwrap().into_configs();
        assert!(!configs.is_empty(), "{} is empty", path.display());
        for config in configs {
            config.latency.validate().unwrap();
        }
    }
}

#[test]
fn invalid_geography_is_rejected() {
    let mut geography = Geography::new_for_test();
    geography.regions.push("unknown".to_string());
    let config = SimulationConfig {
        latency: LatencyModel::Geographic(geography),
        ..Default::default()
    };
    let error = SimulationRunner::new(config).run().err().unwrap();
    assert_eq!(error.kind(), std::io::ErrorKind::InvalidInput);
}

#[test]
fn far_region_observes_commits_later() {
    // Replicas 4 and 9 sit 100 ms (one way) from the other eight, which hold a quorum
    // (7 of 10) among themselves: the far replicas learn of every commit that much later.
    let config = SimulationConfig {
        latency: LatencyModel::Geographic(Geography::new_for_test()),
        ..Default::default()
    };
    let results = SimulationRunner::new(config).run().unwrap();

    assert_eq!(results.outcome, Outcome::Pass);
    let mean_leader_latency_ms = |authority: usize| {
        let (sum, count) = results.metrics[authority]
            .block_latency_sum_and_count(BlockKind::Leader)
            .unwrap();
        1000.0 * sum / count as f64
    };
    let slowest_near = [0, 1, 2, 3, 5, 6, 7, 8]
        .map(mean_leader_latency_ms)
        .into_iter()
        .fold(0.0, f64::max);
    for far in [4, 9] {
        assert!(mean_leader_latency_ms(far) > slowest_near + 50.0);
    }
}

#[test]
fn geographic_run_has_no_spurious_timeouts() {
    // The testbed matrix at n = 10, where Tokyo's links are slower than a round. If a link
    // queued its messages, the validators furthest from Tokyo would fall rounds behind after
    // every Tokyo-led round and never propose their own leader round, which everyone else then
    // waits out: one leader timeout and one direct skip per ten rounds.
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("examples/geography.yaml");
    let mut config = SimulationMode::load(&path)
        .unwrap()
        .into_configs()
        .remove(0);
    config.committee_size = 10;
    config.replica_parameters.consensus = ConsensusProtocol::Mysticeti {
        leader_count: NonZeroUsize::new(2).unwrap(),
    };
    let results = SimulationRunner::new(config).run().unwrap();

    assert_eq!(results.outcome, Outcome::Pass);
    for metrics in &results.metrics {
        assert!(metrics.total_committed_leaders() > 300);
        // One timeout at startup, before the first blocks arrive.
        assert!(metrics.leader_timeouts() <= 1);
        assert_eq!(metrics.direct_skips(), 0);
    }
}

#[test]
fn equivocating_leader() {
    // Mysticeti (n=10, no fast path) with authority 3 sending twin blocks in its
    // leader rounds. The twins split the votes, so no certificate forms and the
    // slot cannot be committed; every voter voted for one twin, so there are no
    // blames and no direct skip either. Every equivocated slot is therefore an
    // indirect skip (observed: 80 of 80), while the other slots slow-commit.
    let result = SimulationRunner::new(SimulationConfig {
        equivocating_leaders: vec![3],
        duration_secs: 40,
        ..Default::default()
    })
    .run()
    .unwrap();

    assert_eq!(result.outcome, Outcome::Pass);
    let equivocator = Authority::from(3usize);
    let decided = result
        .metrics
        .iter()
        .map(|metrics| metrics.decided_leaders_of(equivocator))
        .max();
    assert!(decided.unwrap_or(0) > 0);
    let max_over_replicas = |accessor: fn(&MetricsSnapshot) -> u64| {
        result.metrics.iter().map(accessor).max().unwrap_or(0)
    };
    assert!(max_over_replicas(MetricsSnapshot::indirect_skips) > 0);
    assert_eq!(max_over_replicas(MetricsSnapshot::direct_skips), 0);
    assert_eq!(max_over_replicas(MetricsSnapshot::fast_commits), 0);
    assert!(max_over_replicas(MetricsSnapshot::slow_commits) > 0);
}

#[test]
fn from_yaml() {
    let config = SimulationConfig::default();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("sim.yaml");

    config.print(&path).unwrap();

    let runner = SimulationRunner::from_yaml(&path).unwrap();
    assert_eq!(runner.config().committee_size, 10);
    assert_eq!(runner.config().duration_secs, 20);
}

#[test]
fn star_topology() {
    let config = SimulationConfig {
        topology: NetworkTopology::Star(0),
        duration_secs: 20,
        ..Default::default()
    };
    let runner = SimulationRunner::new(config);
    let results = runner.run().unwrap();

    assert_ne!(results.outcome, Outcome::Diverged);
}

#[test]
fn small_committee() {
    let config = SimulationConfig {
        committee_size: 4,
        duration_secs: 20,
        ..Default::default()
    };
    let runner = SimulationRunner::new(config);
    let results = runner.run().unwrap();

    assert_ne!(results.outcome, Outcome::Diverged);
}

#[test]
fn custom_node_parameters() {
    let config = SimulationConfig {
        replica_parameters: ReplicaParameters {
            consensus: ConsensusProtocol::MahiMahi {
                leader_count: NonZeroUsize::new(1).unwrap(),
                wave_length: 4,
            },
            ..Default::default()
        },
        duration_secs: 20,
        ..Default::default()
    };
    let runner = SimulationRunner::new(config);
    let results = runner.run().unwrap();

    assert_ne!(results.outcome, Outcome::Diverged);
}

#[test]
fn from_example_config() {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("examples/single.yaml");
    let runner = SimulationRunner::from_yaml(&path).unwrap();
    let results = runner.run().unwrap();

    assert_ne!(results.outcome, Outcome::Diverged);
}

#[test]
fn mode_parses_single_mapping() {
    let yaml = "committee_size: 7\nduration_secs: 30\n";
    let configs = serde_yaml::from_str::<SimulationMode>(yaml)
        .unwrap()
        .into_configs();
    assert_eq!(configs.len(), 1);
    assert_eq!(configs[0].committee_size, 7);
    assert_eq!(configs[0].duration_secs, 30);
    assert!(configs[0].name.is_none());
}

#[test]
fn mode_parses_suite_sequence() {
    let yaml = indoc! {"
        -   name: baseline
            committee_size: 4
            duration_secs: 20
        -   name: one-down
            topology:
                oneDown: 0
            duration_secs: 40
    "};
    let configs = serde_yaml::from_str::<SimulationMode>(yaml)
        .unwrap()
        .into_configs();
    assert_eq!(configs.len(), 2);
    assert_eq!(configs[0].name.as_deref(), Some("baseline"));
    assert_eq!(configs[0].committee_size, 4);
    assert_eq!(configs[1].name.as_deref(), Some("one-down"));
    assert!(matches!(configs[1].topology, NetworkTopology::OneDown(0)));
}

#[test]
fn same_seed_gives_identical_results() {
    // Jitter reorders arrivals, so blocks reach a replica before their parents. The 40 s duration
    // ends on a cleanup tick. Neither may change the outcome of a seeded run.
    let full_mesh = SimulationConfig {
        committee_size: 20,
        duration_secs: 40,
        jitter: Some(ExponentialJitter {
            mean_ms: 75,
            cap_ms: 400,
        }),
        ..Default::default()
    };
    // Overlapping partitions leave blocks missing long enough for replicas to fetch them.
    let partition = SimulationConfig {
        committee_size: 10,
        topology: NetworkTopology::Partition(vec![
            vec![0, 1, 2, 3, 4, 5, 6],
            vec![0, 1, 2, 3, 7, 8, 9],
        ]),
        ..full_mesh.clone()
    };
    // Utilization timers measure the host's wall clock, and the global in-memory block gauges
    // count every block alive in the test process, not just this simulation's.
    let run = |config: &SimulationConfig| {
        let results = SimulationRunner::new(config.clone()).run().unwrap();
        results
            .metrics
            .iter()
            .flat_map(|metrics| {
                let text = metrics.to_prometheus_text();
                text.lines().map(String::from).collect::<Vec<_>>()
            })
            .filter(|line| {
                !line.starts_with('#') && !line.contains("util") && !line.contains("global_")
            })
            .collect::<Vec<_>>()
    };
    for config in [&full_mesh, &partition] {
        let first = run(config);
        assert!(!first.is_empty());
        // Each repeat gets fresh hasher keys and `select!` RNG state, so lost determinism shows.
        for attempt in 1..=5 {
            let again = run(config);
            let differing = first.iter().zip(&again).find(|(was, now)| was != now);
            assert!(
                again == first,
                "run {attempt} differs from the first: {differing:?}"
            );
        }
    }
}

#[test]
fn network_partition() {
    let config = SimulationConfig {
        topology: NetworkTopology::Partition(vec![vec![0, 1], vec![2, 3, 4, 5, 6, 7, 8, 9]]),
        duration_secs: 40,
        ..Default::default()
    };
    let runner = SimulationRunner::new(config);
    let results = runner.run().unwrap();

    assert_ne!(results.outcome, Outcome::Diverged);
}

#[test]
fn the_pull_keeps_a_lossy_network_live() {
    let commits = |pull: bool| {
        let mut config = SimulationConfig {
            duration_secs: 20,
            loss: Some(LossConfig::new(0.01)),
            ..Default::default()
        };
        if pull {
            config.replica_parameters.dag.sync = SyncParameters {
                stream_backlog: true,
                resubscribe_ms: Some(1000),
                coding: None,
                pull: Some(PullParameters {
                    timer_ms: 100,
                    ..Default::default()
                }),
            };
        }
        let result = SimulationRunner::new(config).run().unwrap();
        assert_ne!(result.outcome, Outcome::Diverged);
        result.storages[0].iter_commits().count()
    };
    // At 1% packet loss the stock fetcher waits 15 s for each lost block; the pull asks the
    // holders within about a round.
    let stock = commits(false);
    let pulled = commits(true);
    assert!(
        pulled > 5 * stock.max(1),
        "{pulled} commits with the pull, {stock} without"
    );
}

#[test]
fn the_reactive_build_rule_stops_waiting_for_skipped_leaders() {
    let commits = |build: BuildRule| {
        let mut config = SimulationConfig {
            committee_size: 10,
            duration_secs: 20,
            loss: Some(LossConfig::new(0.002)),
            ..Default::default()
        };
        config.replica_parameters.consensus = ConsensusProtocol::Mysticeti {
            leader_count: NonZeroUsize::new(1).unwrap(),
        };
        config.replica_parameters.dag.build = build;
        config.replica_parameters.dag.sync = SyncParameters {
            stream_backlog: true,
            resubscribe_ms: Some(1000),
            coding: None,
            pull: Some(PullParameters {
                timer_ms: 100,
                ..Default::default()
            }),
        };
        let result = SimulationRunner::new(config).run().unwrap();
        assert_eq!(result.outcome, Outcome::Pass);
        result.storages[0].iter_commits().count()
    };
    // Under loss a lagging leader can jump a round; the stock rule then waits out the round
    // timeout for a leader block that will never exist.
    let stock = commits(BuildRule::Stock);
    let reactive = commits(BuildRule::Reactive);
    assert!(
        10 * reactive > 11 * stock,
        "{reactive} commits with the reactive rule, {stock} with the stock rule"
    );
}

#[test]
fn a_slow_downlink_delays_a_rejoining_node() {
    // The time from the restart until the restarted node builds at the round node 0 reached.
    let catch_up = |downlink_mbps: Option<f64>| {
        let mut config = SimulationConfig {
            committee_size: 4,
            duration_secs: 30,
            record_events: true,
            downlink: downlink_mbps.map(UplinkConfig::new),
            crashes: vec![Crash {
                node: 1,
                at_secs: 2.0,
                restart_after_secs: Some(20.0),
            }],
            ..Default::default()
        };
        config.replica_parameters.dag.sync.stream_backlog = true;
        let result = SimulationRunner::new(config).run().unwrap();
        assert_eq!(result.outcome, Outcome::Pass);
        let built = |node: usize| -> Vec<(u64, u64)> {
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
        };
        let up = 22_000_000_000;
        let others = built(0);
        built(1)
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
            .expect("the node catches up")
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

#[test]
fn a_choppy_network_stays_consistent_and_live() {
    let mut config = SimulationConfig {
        committee_size: 7,
        duration_secs: 20,
        loss: Some(LossConfig {
            nodes: vec![NodeLoss {
                node: 2,
                sender: 0.0,
                receiver: 0.3,
                from_secs: 5.0,
                until_secs: Some(10.0),
            }],
            bursts: Some(Bursts {
                good_secs: 2.0,
                bad_secs: 0.2,
                bad_loss: 0.5,
                scope: Default::default(),
            }),
            delay_steps: vec![
                DelayStep {
                    at_secs: 12.0,
                    mean_ms: 100.0,
                },
                DelayStep {
                    at_secs: 15.0,
                    mean_ms: 0.0,
                },
            ],
            ..LossConfig::new(0.001)
        }),
        ..Default::default()
    };
    config.replica_parameters.dag.build = BuildRule::Reactive;
    config.replica_parameters.dag.sync = SyncParameters {
        stream_backlog: true,
        resubscribe_ms: Some(1000),
        coding: None,
        pull: Some(PullParameters {
            timer_ms: 100,
            ..Default::default()
        }),
    };
    let result = SimulationRunner::new(config).run().unwrap();
    assert_eq!(result.outcome, Outcome::Pass);
    // About 200 rounds without impairments; every node must still commit through them.
    for (node, storage) in result.storages.iter().enumerate() {
        let commits = storage.iter_commits().count();
        assert!(commits > 20, "node {node} committed {commits}");
    }
}

#[test]
fn the_adaptive_pull_does_not_flood_a_rejoining_node() {
    // A node rejoins over 10 Mb/s links: the answers to its requests queue behind its
    // history on the downlink, so a fixed timer asks again before they arrive.
    let responses = |adaptive: Option<AdaptivePull>| {
        let link = UplinkConfig {
            buffer_bytes: Some(1_000_000),
            ..UplinkConfig::new(10.0)
        };
        let mut config = SimulationConfig {
            committee_size: 10,
            duration_secs: 30,
            uplink: Some(link.clone()),
            downlink: Some(link),
            crashes: vec![Crash {
                node: 7,
                at_secs: 2.0,
                restart_after_secs: Some(15.0),
            }],
            ..Default::default()
        };
        config.replica_parameters.consensus = ConsensusProtocol::Mysticeti {
            leader_count: NonZeroUsize::new(1).unwrap(),
        };
        config.replica_parameters.dag.build = BuildRule::Reactive;
        config.replica_parameters.dag.sync = SyncParameters {
            stream_backlog: true,
            resubscribe_ms: Some(1000),
            coding: None,
            pull: Some(PullParameters {
                timer_ms: 100,
                adaptive,
                ..Default::default()
            }),
        };
        let result = SimulationRunner::new(config).run().unwrap();
        assert_eq!(result.outcome, Outcome::Pass);
        result
            .metrics
            .iter()
            .map(|metrics| metrics.message_bytes_sent(MessageKind::Response))
            .sum::<u64>()
    };
    let fixed = responses(None);
    let adaptive = responses(Some(AdaptivePull::default()));
    assert!(
        3 * adaptive < 2 * fixed,
        "{adaptive} bytes of responses with the adaptive pull, {fixed} with the fixed timer"
    );
}

#[test]
fn the_adaptive_pull_keeps_a_lossy_network_live() {
    let mut config = SimulationConfig {
        committee_size: 10,
        duration_secs: 20,
        loss: Some(LossConfig::new(0.01)),
        ..Default::default()
    };
    config.replica_parameters.dag.build = BuildRule::Reactive;
    config.replica_parameters.dag.sync = SyncParameters {
        stream_backlog: true,
        resubscribe_ms: Some(1000),
        coding: None,
        pull: Some(PullParameters {
            timer_ms: 100,
            adaptive: Some(AdaptivePull::default()),
            ..Default::default()
        }),
    };
    let result = SimulationRunner::new(config).run().unwrap();
    assert_eq!(result.outcome, Outcome::Pass);
    // The stock fetcher commits a handful of leaders in this run (see the test above).
    let commits = result.storages[0].iter_commits().count();
    assert!(commits > 50, "{commits} commits");
}

#[test]
fn the_sparse_kpartial_design_commits_under_both_rules() {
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
            duration_secs: 10,
            record_events: true,
            ..Default::default()
        };
        config.replica_parameters.consensus = protocol.clone();
        config.replica_parameters.dag.design = Design::Kpartial {
            depth: 1000,
            sparse: true,
            output: None,
        };
        let result = SimulationRunner::new(config).run().unwrap();
        assert_eq!(result.outcome, Outcome::Pass, "{protocol:?}");
        let commits = result.storages[0].iter_commits().count();
        assert!(commits > 50, "{protocol:?}: {commits} commits");
        // Most blocks reference their own and the leader's block alone.
        let (sparse, all) = result
            .events
            .iter()
            .filter_map(|event| match event {
                Event::Built { includes, .. } => Some(includes.len() == 2),
                _ => None,
            })
            .fold((0, 0), |(s, a), sparse| (s + sparse as usize, a + 1));
        assert!(
            2 * sparse > all,
            "{protocol:?}: {sparse} of {all} blocks sparse"
        );
    }
}

#[test]
fn the_sparse_design_stays_live_under_loss() {
    // The threshold clock moves up on one block of a higher round; a sparse block brings no
    // quorum of the round below with it, so a builder that trusted the clock built invalid
    // sparse blocks on non-leaders, which every other node rejected, and the run froze.
    for seed in 1..=3 {
        let mut config = SimulationConfig {
            committee_size: 10,
            duration_secs: 30,
            rng_seed: seed,
            record_events: true,
            loss: Some(LossConfig::new(0.001)),
            ..Default::default()
        };
        config.replica_parameters.consensus = ConsensusProtocol::BlueBottlePartiallySynchronous {
            leader_count: NonZeroUsize::new(1).unwrap(),
        };
        config.replica_parameters.dag.build = BuildRule::Reactive;
        config.replica_parameters.dag.design = Design::Kpartial {
            depth: 1000,
            sparse: true,
            output: None,
        };
        config.replica_parameters.dag.sync = SyncParameters {
            stream_backlog: true,
            resubscribe_ms: Some(1000),
            coding: None,
            pull: Some(PullParameters {
                timer_ms: 100,
                adaptive: Some(AdaptivePull::default()),
                ..Default::default()
            }),
        };
        let result = SimulationRunner::new(config).run().unwrap();
        assert_eq!(result.outcome, Outcome::Pass);
        let last = result
            .events
            .iter()
            .filter_map(|event| match event {
                Event::Built { time_ns, .. } => Some(*time_ns),
                _ => None,
            })
            .max()
            .unwrap();
        assert!(
            last > 28_000_000_000,
            "seed {seed}: the last block was built at {last} ns"
        );
    }
}

#[test]
fn a_poorly_connected_node_has_blocks_excluded_and_proposes_their_transactions_again() {
    // Node 4 loses 30% of the packets it sends: its blocks arrive late, after the leaders that
    // would have output them.
    let config: SimulationConfig = serde_yaml::from_str(indoc! {"
        committee_size: 10
        duration_secs: 20
        rng_seed: 1
        replica_parameters:
          consensus: {protocol: mysticeti, leader_count: 1}
          dag:
            build: reactive
            design: {kpartial: {depth: 6, sparse: true}}
            sync: {stream_backlog: true, resubscribe_ms: 1000, pull: {timer_ms: 100, adaptive: {}}}
        load_generator: {load: 100, transaction_size: 512, initial_delay: 0s}
        uplink: {rate_mbps: 1000, buffer_bytes: 4000000}
        downlink: {rate_mbps: 1000, buffer_bytes: 4000000}
        loss: {packet_loss: 0.0, nodes: [{node: 4, sender: 0.3}]}
    "})
    .unwrap();
    let result = SimulationRunner::new(config).run().unwrap();
    assert_eq!(result.outcome, Outcome::Pass);
    // Only the node whose blocks arrive late has blocks excluded.
    let excluded: Vec<u64> = result
        .metrics
        .iter()
        .map(|m| m.scalar_for_test("excluded_blocks_total"))
        .collect();
    assert!(excluded[4] > 0, "excluded {excluded:?}");
    assert!(
        excluded
            .iter()
            .enumerate()
            .all(|(i, &e)| i == 4 || e <= excluded[4]),
        "excluded {excluded:?}"
    );
    assert!(result.metrics[4].scalar_for_test("reproposed_transactions_total") > 0);
}

#[test]
fn the_kpartial_designs_repeat_on_the_same_seed() {
    // Under loss, with an equivocating leader and the adaptive pull: every choice among twins,
    // and every order of arrivals fed to the pull's control, is fixed.
    let config = || -> SimulationConfig {
        serde_yaml::from_str(indoc! {"
            committee_size: 10
            duration_secs: 10
            rng_seed: 3
            record_events: true
            equivocating_leaders: [3]
            replica_parameters:
              consensus: {protocol: mysticeti, leader_count: 1}
              dag:
                build: reactive
                design: {kpartial: {depth: 6, sparse: true}}
                sync: {stream_backlog: true, resubscribe_ms: 1000, pull: {timer_ms: 100, adaptive: {}}}
            loss: {packet_loss: 0.01}
        "})
        .unwrap()
    };
    let first = SimulationRunner::new(config()).run().unwrap();
    let second = SimulationRunner::new(config()).run().unwrap();
    assert_eq!(first.outcome, Outcome::Pass);
    assert!(first.events == second.events, "two runs on one seed differ");
}

#[test]
fn a_dag_with_f_consecutive_crashed_keeps_building() {
    // At n = 50, f nodes with consecutive indices crash (f = 16 for Mysticeti, 9 for Blue Bottle),
    // so round robin skips f leaders in a row, more than D = 6: a test of safety and liveness only,
    // left out of the performance comparison (negligible probability). For Blue Bottle the 41 live
    // nodes are exactly a quorum, so each needs every live node's blocks. A block a crashed node
    // built just before crashing reached some nodes only; in a sparse DAG it is referenced by its
    // author's next block alone, so the pull must find other holders, and they must answer from
    // blocks held but not admitted.
    for (protocol, f) in [
        ("mysticeti", 16u64),
        ("blue-bottle-partially-synchronous", 9),
    ] {
        let crashes: Vec<String> = (1..=f)
            .map(|node| format!("{{node: {node}, at_secs: 1.0}}"))
            .collect();
        let config: SimulationConfig = serde_yaml::from_str(&format!(
            indoc! {"
            committee_size: 50
            duration_secs: 10
            rng_seed: 1
            record_events: true
            replica_parameters:
              consensus: {{protocol: {}, leader_count: 1}}
              dag:
                build: reactive
                design: {{kpartial: {{depth: 6, sparse: true}}}}
                sync: {{stream_backlog: true, resubscribe_ms: 1000, pull: {{timer_ms: 100, adaptive: {{}}}}}}
            load_generator: {{load: 100, transaction_size: 512, initial_delay: 0s}}
            uplink: {{rate_mbps: 1000, buffer_bytes: 4000000}}
            downlink: {{rate_mbps: 1000, buffer_bytes: 4000000}}
            loss: {{packet_loss: 0.001}}
            crashes: [{}]
        "},
            protocol,
            crashes.join(", ")
        ))
        .unwrap();
        let result = SimulationRunner::new(config).run().unwrap();
        // Pass: the committed prefixes agree.
        assert_eq!(result.outcome, Outcome::Pass, "{protocol}");
        let highest = result
            .events
            .iter()
            .filter_map(|event| match event {
                Event::Built { block, .. } => Some(block.round),
                _ => None,
            })
            .max()
            .unwrap();
        // About 30 rounds in 10 s; the stall of the pull stopped them at round 9.
        assert!(
            highest > 20,
            "{protocol}: the nodes stopped at round {highest}"
        );
        // Every live node outputs a leader above the run of crashed leaders (rounds 1 to f).
        for node in (0..50u64).filter(|node| !(1..=f).contains(node)) {
            assert!(
                result.events.iter().any(|event| matches!(event,
                    Event::Output { node: n, leader, .. }
                        if n.index() as u64 == node && leader.round > f + 2)),
                "{protocol}: node {node} outputs no leader above round {}",
                f + 2
            );
        }
    }
}

#[test]
fn a_lossy_receiver_completes_blocks_from_fragments_and_keeps_up() {
    // Node 3 loses 20% of the packets it receives: a block of four packets or more reaches it
    // whole less than half the time. It keeps the fragments that arrive and asks for the rest,
    // so it admits blocks in about a round trip and builds most rounds.
    let config: SimulationConfig = serde_yaml::from_str(indoc! {"
        committee_size: 10
        duration_secs: 10
        rng_seed: 1
        record_events: true
        replica_parameters:
          consensus: {protocol: mysticeti, leader_count: 1}
          dag:
            build: reactive
            design: {kpartial: {depth: 6, sparse: true}}
            sync: {stream_backlog: true, resubscribe_ms: 1000, pull: {timer_ms: 100, adaptive: {}}}
        load_generator: {load: 400, transaction_size: 512, initial_delay: 0s}
        uplink: {rate_mbps: 1000, buffer_bytes: 4000000}
        downlink: {rate_mbps: 1000, buffer_bytes: 4000000}
        loss: {packet_loss: 0.001, nodes: [{node: 3, receiver: 0.2}]}
    "})
    .unwrap();
    let result = SimulationRunner::new(config).run().unwrap();
    assert_eq!(result.outcome, Outcome::Pass);
    let built = |node: u64| -> Vec<u64> {
        result
            .events
            .iter()
            .filter_map(|event| match event {
                Event::Built { node: n, block, .. } if n.index() as u64 == node => {
                    Some(block.round)
                }
                _ => None,
            })
            .collect()
    };
    let highest = built(0).into_iter().max().unwrap();
    let lossy = built(3).len() as u64;
    assert!(
        2 * lossy > highest,
        "node 3 built {lossy} blocks; the others reached round {highest}"
    );
}

#[test]
fn a_subscription_lost_to_a_lossy_receiver_is_renewed() {
    // Node 3 loses half the packets it receives, the subscribes of its peers among them. It
    // still sends them requests, so a link from it is never quiet; a peer renews its
    // subscription when none of node 3's own blocks has arrived for a while, and then
    // receives node 3's blocks as they are built.
    let config: SimulationConfig = serde_yaml::from_str(indoc! {"
        committee_size: 10
        duration_secs: 10
        rng_seed: 1
        record_events: true
        replica_parameters:
          consensus: {protocol: mysticeti, leader_count: 1}
          dag:
            build: reactive
            design: {kpartial: {depth: 6, sparse: true}}
            sync: {stream_backlog: true, resubscribe_ms: 1000, pull: {timer_ms: 100, adaptive: {}}}
        load_generator: {load: 100, transaction_size: 512, initial_delay: 0s}
        uplink: {rate_mbps: 1000, buffer_bytes: 4000000}
        downlink: {rate_mbps: 1000, buffer_bytes: 4000000}
        loss: {packet_loss: 0.001, nodes: [{node: 3, receiver: 0.5}]}
    "})
    .unwrap();
    let result = SimulationRunner::new(config).run().unwrap();
    assert_eq!(result.outcome, Outcome::Pass);
    let mut built = HashMap::new();
    let mut delays: HashMap<u64, Vec<u64>> = HashMap::new();
    for event in &result.events {
        match event {
            Event::Built { block, time_ns, .. } if block.author == Authority::new(3) => {
                built.insert(block.round, *time_ns);
            }
            Event::Admitted {
                node,
                block,
                time_ns,
            } if block.author == Authority::new(3) && *time_ns > 3_000_000_000 => {
                if let Some(at) = built.get(&block.round) {
                    delays
                        .entry(node.index() as u64)
                        .or_default()
                        .push(time_ns - at);
                }
            }
            _ => {}
        }
    }
    assert_eq!(delays.len(), 9, "every other node admits node 3's blocks");
    let mut medians: Vec<(u64, u64)> = delays
        .into_iter()
        .map(|(node, mut delay)| {
            delay.sort();
            (node, delay[delay.len() / 2] / 1_000_000)
        })
        .collect();
    medians.sort();
    for (node, median) in medians {
        assert!(
            median < 200,
            "node {node} admits node 3's blocks {median} ms late"
        );
    }
}

#[test]
fn every_design_with_window_bitmaps_passes_under_bursts() {
    // Blocks carry the bitmap of their window (to depth 6), and a replica asks for the window's
    // gaps by slot. Under bursts of loss, for both rules and every design, runs still agree.
    for protocol in ["mysticeti", "blue-bottle-partially-synchronous"] {
        for design in [
            "stock",
            "{kpartial: {depth: 6, sparse: false}}",
            "{kpartial: {depth: 6, sparse: true}}",
        ] {
            let config: SimulationConfig = serde_yaml::from_str(&format!(
                indoc! {"
                committee_size: 10
                duration_secs: 10
                rng_seed: 1
                record_events: true
                replica_parameters:
                  consensus: {{protocol: {}, leader_count: 1}}
                  dag:
                    build: reactive
                    design: {}
                    sync:
                      stream_backlog: true
                      resubscribe_ms: 1000
                      pull: {{timer_ms: 100, adaptive: {{}}, bitmap: true}}
                load_generator: {{load: 100, transaction_size: 512, initial_delay: 0s}}
                uplink: {{rate_mbps: 1000, buffer_bytes: 4000000}}
                downlink: {{rate_mbps: 1000, buffer_bytes: 4000000}}
                loss: {{packet_loss: 0.001, bursts: {{good_secs: 2.0, bad_secs: 0.5, bad_loss: 0.2}}}}
            "},
                protocol, design
            ))
            .unwrap();
            let result = SimulationRunner::new(config).run().unwrap();
            assert_eq!(result.outcome, Outcome::Pass, "{protocol}, {design}");
            let highest = result
                .events
                .iter()
                .filter_map(|event| match event {
                    Event::Built { block, .. } => Some(block.round),
                    _ => None,
                })
                .max()
                .unwrap();
            assert!(highest > 20, "{protocol}, {design}: round {highest}");
        }
    }
}

#[test]
fn coded_symbols_with_real_payloads_repair_lost_fragments() {
    // At 2% loss, with coded symbols whose payloads are real XORs of fragments, replicas decode
    // most of the fragments they lose and pull few; for both rules, sparse K-partial, runs agree.
    for protocol in ["mysticeti", "blue-bottle-partially-synchronous"] {
        let run = |coding: &str| {
            let config: SimulationConfig = serde_yaml::from_str(&format!(
                indoc! {"
                committee_size: 10
                duration_secs: 10
                rng_seed: 1
                replica_parameters:
                  consensus: {{protocol: {}, leader_count: 1}}
                  dag:
                    build: reactive
                    design: {{kpartial: {{depth: 6, sparse: true}}}}
                    sync:
                      stream_backlog: true
                      resubscribe_ms: 1000
                      pull: {{timer_ms: 100, adaptive: {{}}}}
                      {}
                load_generator: {{load: 100, transaction_size: 512, initial_delay: 0s}}
                uplink: {{rate_mbps: 1000, buffer_bytes: 4000000}}
                downlink: {{rate_mbps: 1000, buffer_bytes: 4000000}}
                loss: {{packet_loss: 0.02}}
            "},
                protocol, coding
            ))
            .unwrap();
            let result = SimulationRunner::new(config).run().unwrap();
            assert_eq!(result.outcome, Outcome::Pass, "{protocol}, {coding}");
            let sum =
                |f: &dyn Fn(&MetricsSnapshot) -> u64| result.metrics.iter().map(f).sum::<u64>();
            (
                sum(&|m| m.scalar_for_test("decoded_fragments_total")),
                sum(&|m| m.message_bytes_sent(MessageKind::Request)),
            )
        };
        let (decoded, coded_requests) = run("coding: {loss: 0.02, virtual_payload: false}");
        let (none, pull_requests) = run("");
        assert_eq!(none, 0);
        assert!(decoded > 100, "{protocol}: {decoded} fragments decoded");
        assert!(
            2 * coded_requests < pull_requests,
            "{protocol}: request bytes {coded_requests} with symbols, {pull_requests} without"
        );
    }
}

#[test]
fn every_coding_trigger_decodes_and_passes() {
    // Each trigger, at 2% loss on sparse K-partial Mysticeti: runs agree and symbols repair.
    for trigger in ["held", "held-below", "build", "hybrid"] {
        let config: SimulationConfig = serde_yaml::from_str(&format!(
            indoc! {"
            committee_size: 10
            duration_secs: 10
            rng_seed: 1
            replica_parameters:
              consensus: {{protocol: mysticeti, leader_count: 1}}
              dag:
                build: reactive
                design: {{kpartial: {{depth: 6, sparse: true}}}}
                sync:
                  stream_backlog: true
                  resubscribe_ms: 1000
                  pull: {{timer_ms: 100, adaptive: {{}}, bitmap: true}}
                  coding: {{loss: 0.02, trigger: {}, virtual_payload: true}}
            load_generator: {{load: 100, transaction_size: 512, initial_delay: 0s}}
            uplink: {{rate_mbps: 1000, buffer_bytes: 4000000}}
            downlink: {{rate_mbps: 1000, buffer_bytes: 4000000}}
            loss: {{packet_loss: 0.02}}
        "},
            trigger
        ))
        .unwrap();
        let result = SimulationRunner::new(config).run().unwrap();
        assert_eq!(result.outcome, Outcome::Pass, "{trigger}");
        let decoded: u64 = result
            .metrics
            .iter()
            .map(|m| m.scalar_for_test("decoded_fragments_total"))
            .sum();
        assert!(decoded > 100, "{trigger}: {decoded} fragments decoded");
    }
}
