// Copyright (c) Mysten Labs, Inc.
// SPDX-License-Identifier: Apache-2.0

use std::{
    io,
    path::{Path, PathBuf},
    pin::pin,
    sync::Arc,
    time::Duration,
};

use consensus::committer::Committer;
use dag::{
    authority::Authority,
    config::{ConfigError, ImportExport},
    consensus::CommittedSubDag,
    context::Ctx,
    core::syncer::Syncer,
    events::EventLog,
    metrics::Metrics,
    storage::Storage,
};
use rand::{SeedableRng, rngs::StdRng};
use replica::{
    builder::{ReplicaBuilder, StorageKind},
    config::{LoadGeneratorConfig, PrivateReplicaConfig, PublicReplicaConfig},
    replica::ReplicaHandle,
    result::{MetricsSample, RunKind, RunResult},
};
use tokio::{select, sync::mpsc};

use crate::{
    config::{NetworkTopology, SimulationConfig},
    context::SimulatorContext,
    executor::{JoinHandle, SimulatorExecutor},
    latency::LatencyModel,
    network::SimulatedNetwork,
    tracing::SimulatorTracing,
};

/// Upper bounds (s) of the simulated replicas' latency histograms: 10 ms steps up to 1 s, so
/// percentiles stay precise wherever the link delays put them, then coarser out to 30 s. Real
/// replicas keep the default, coarser buckets.
fn latency_buckets() -> Vec<f64> {
    let fine = (1..=100).map(|step| f64::from(step) / 100.0);
    let tail = [
        1.25, 1.5, 1.75, 2., 2.5, 3., 4., 5., 7.5, 10., 15., 20., 30.,
    ];
    fine.chain(tail).collect()
}

pub struct SimulationRunner {
    config: SimulationConfig,
}

impl SimulationRunner {
    pub fn new(config: SimulationConfig) -> Self {
        Self { config }
    }

    pub fn from_yaml(path: impl AsRef<Path>) -> Result<Self, ConfigError> {
        let config = SimulationConfig::load(path)?;
        Ok(Self::new(config))
    }

    pub fn config(&self) -> &SimulationConfig {
        &self.config
    }

    /// Run the simulation to completion and return the result.
    ///
    /// Executes inside a deterministic discrete-event simulator:
    /// all time is simulated, no real wall-clock time elapses.
    pub fn run(self) -> io::Result<RunResult<SimulationConfig>> {
        let _guard = SimulatorTracing::new().setup().ok();
        let rng = StdRng::seed_from_u64(self.config.rng_seed);
        let Self { config } = self;
        config
            .latency
            .validate()
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))?;
        SimulatorExecutor::run(rng, async move {
            let state = SimulationState::setup(config).await;
            state.apply_topology().await;
            let samples = state.run_and_sample().await;
            let result = state.collect_result().await?;
            Ok(result.with_samples(samples))
        })
    }
}

struct SimulationState {
    config: SimulationConfig,
    network: SimulatedNetwork,
    replicas: Vec<ReplicaHandle<SimulatorContext>>,
    /// Each replica's live metrics, read by the in-run sampler.
    metrics: Vec<Arc<Metrics>>,
    /// Every replica's events, when the config records them.
    events: Option<Arc<EventLog>>,
    /// JoinHandles for any load generators we started, so they stay alive for the duration
    /// of the simulation.
    _load_generators: Vec<JoinHandle<()>>,
}

impl SimulatedNetwork {
    /// A fully connected committee with default parameters. The returned network must be
    /// kept alive for the duration of the run.
    #[cfg(any(test, feature = "test-utils"))]
    pub async fn new_for_test(
        committee_size: usize,
    ) -> (Self, Vec<ReplicaHandle<SimulatorContext>>) {
        Self::new_for_test_with_commit_consumers(vec![None; committee_size]).await
    }

    /// Like [`SimulatedNetwork::new_for_test`], with one optional commit consumer per
    /// replica.
    #[cfg(any(test, feature = "test-utils"))]
    pub async fn new_for_test_with_commit_consumers(
        commit_consumers: Vec<Option<mpsc::Sender<CommittedSubDag>>>,
    ) -> (Self, Vec<ReplicaHandle<SimulatorContext>>) {
        let public_config = PublicReplicaConfig::new_for_tests(commit_consumers.len());
        let latency = LatencyModel::default();
        let (network, replicas, _, _) =
            SimulationState::build_replicas(public_config, latency, None, commit_consumers, None)
                .await;
        network.connect_all().await;
        (network, replicas)
    }
}

impl SimulationState {
    /// Build a committee of simulated replicas wired through a [`SimulatedNetwork`]. The
    /// committee is derived from `public_config`; `commit_consumers` holds one optional
    /// consumer per replica.
    async fn build_replicas(
        public_config: PublicReplicaConfig,
        latency: LatencyModel,
        load_generator: Option<LoadGeneratorConfig>,
        commit_consumers: Vec<Option<mpsc::Sender<CommittedSubDag>>>,
        events: Option<Arc<EventLog>>,
    ) -> (
        SimulatedNetwork,
        Vec<ReplicaHandle<SimulatorContext>>,
        Vec<JoinHandle<()>>,
        Vec<Arc<Metrics>>,
    ) {
        let committee = public_config.committee();
        let committee_size = committee.len();
        assert_eq!(commit_consumers.len(), committee_size);
        let (network, networks) = SimulatedNetwork::new(&committee, latency);

        // The simulator doesn't touch disk; the WAL path in the private
        // configs is unused once we override storage with `InMemory`.
        let private_configs =
            PrivateReplicaConfig::new_for_benchmarks(&PathBuf::from("simulator"), committee_size);

        let mut replicas = Vec::with_capacity(committee_size);
        let mut load_generators = Vec::new();
        let mut metrics_handles = Vec::with_capacity(committee_size);
        let latency_buckets = latency_buckets();
        for (i, ((node_network, private_config), commit_consumer)) in networks
            .into_iter()
            .zip(private_configs)
            .zip(commit_consumers)
            .enumerate()
        {
            let authority = Authority::from(i);
            let metrics =
                Metrics::new_for_test_with_latency_buckets(committee_size, &latency_buckets);
            if let Some(events) = &events {
                metrics.set_event_sink(events.clone());
            }
            metrics_handles.push(metrics.clone());
            let mut builder = ReplicaBuilder::new(authority, public_config.clone(), private_config)
                .with_storage(StorageKind::Ephemeral)
                .with_simulated_crypto()
                .with_metrics(metrics)
                .with_network(node_network);
            if let Some(commit_consumer) = commit_consumer {
                builder = builder.with_commit_consumer(commit_consumer);
            }
            let mut handle = builder
                .build()
                .run::<SimulatorContext>()
                .await
                .expect("simulator replica build must not fail");
            if let Some(load_generator) = load_generator.clone() {
                load_generators.push(handle.start_load_generator(load_generator));
            }
            replicas.push(handle);
        }
        (network, replicas, load_generators, metrics_handles)
    }

    async fn setup(config: SimulationConfig) -> Self {
        let public_config = PublicReplicaConfig::new_for_tests(config.committee_size)
            .with_parameters(config.replica_parameters.clone());
        let protocol = config
            .replica_parameters
            .consensus
            .to_protocol(&public_config.committee())
            .expect("invalid consensus protocol");
        let commit_consumers = vec![None; config.committee_size];
        let events = config.record_events.then(|| Arc::new(EventLog::default()));
        let (network, replicas, load_generators, metrics) = Self::build_replicas(
            public_config,
            config.latency.clone(),
            config.load_generator.clone(),
            commit_consumers,
            events.clone(),
        )
        .await;
        // Connections are only wired in `apply_topology`, so the shim sees every link.
        let network = network
            .with_equivocating_leaders(
                &config.equivocating_leaders,
                protocol.leader_count.get(),
                protocol.leader_election,
            )
            .with_jitter(config.jitter);

        Self {
            config,
            network,
            replicas,
            metrics,
            events,
            _load_generators: load_generators,
        }
    }

    /// Run for the configured duration, snapshotting every replica's metrics every
    /// `sample_interval_secs` and at the end, when it is set.
    async fn run_and_sample(&self) -> Vec<MetricsSample> {
        // Register the end-of-run timer first in both modes, so sampling never reorders it
        // against replica events due at the same time.
        let mut end = pin!(SimulatorContext::sleep(self.config.duration()));
        let Some(interval) = self.config.sample_interval_secs else {
            end.await;
            return Vec::new();
        };
        let interval = Duration::from_secs(interval.get());
        let mut samples = Vec::new();
        let mut elapsed = Duration::ZERO;
        loop {
            // Biased: at a tie with the end of the run, take the final sample only once.
            select! {
                biased;
                _ = &mut end => break,
                _ = SimulatorContext::sleep(interval) => {
                    elapsed += interval;
                    samples.push(self.sample(elapsed));
                }
            }
        }
        samples.push(self.sample(self.config.duration()));
        samples
    }

    fn sample(&self, time: Duration) -> MetricsSample {
        MetricsSample {
            time,
            metrics: self
                .metrics
                .iter()
                .map(|metrics| metrics.collect())
                .collect(),
        }
    }

    async fn apply_topology(&self) {
        match &self.config.topology {
            NetworkTopology::FullMesh => {
                self.network.connect_all().await;
            }
            NetworkTopology::OneDown(node) => {
                let excluded = *node;
                self.network.connect_some(|a, _b| a != excluded).await;
            }
            NetworkTopology::Partition(groups) => {
                self.network
                    .connect_some(|a, b| {
                        groups
                            .iter()
                            .any(|group| group.contains(&a) && group.contains(&b))
                    })
                    .await;
            }
            NetworkTopology::Star(center) => {
                let center = *center;
                self.network
                    .connect_some(|a, b| a == center || b == center)
                    .await;
            }
        }
    }

    async fn collect_result(self) -> io::Result<RunResult<SimulationConfig>> {
        let Self {
            config,
            replicas,
            events,
            ..
        } = self;
        let duration = config.duration();
        let syncers: Vec<Syncer<SimulatorContext, Committer>> =
            futures::future::join_all(replicas.into_iter().map(ReplicaHandle::shutdown)).await;
        let metrics: Vec<_> = syncers
            .iter()
            .map(|syncer| syncer.core().metrics.collect())
            .collect();
        let storages: Vec<Storage> = syncers.into_iter().map(Syncer::into_storage).collect();

        let events = events.map(|log| log.take()).unwrap_or_default();
        Ok(
            RunResult::new(metrics, storages, config, duration, RunKind::Simulation)
                .with_events(events),
        )
    }
}
