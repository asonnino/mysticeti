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
    sync::network::Network,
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
    config::SimulationConfig,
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
        if let Some(loss) = &config.loss {
            loss.validate_for(config.committee_size)
                .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))?;
        }
        if let Some(tcp) = &config.tcp {
            tcp.validate()
                .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))?;
        }
        for link in config.uplink.iter().chain(&config.downlink) {
            link.validate()
                .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))?;
        }
        config
            .validate_crashes()
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))?;
        SimulatorExecutor::run(rng, async move {
            let mut state = SimulationState::setup(config).await;
            state.apply_topology().await;
            let samples = state.run_and_sample().await;
            let result = state.collect_result().await?;
            Ok(result.with_samples(samples))
        })
    }
}

struct SimulationState {
    config: SimulationConfig,
    public_config: PublicReplicaConfig,
    network: SimulatedNetwork,
    /// The running replica of each node; `None` while it is down.
    replicas: Vec<Option<ReplicaHandle<SimulatorContext>>>,
    /// The storage a node that is down left behind.
    stopped: Vec<Option<Storage>>,
    /// Each replica's live metrics, read by the in-run sampler; kept across restarts.
    metrics: Vec<Arc<Metrics>>,
    /// Every replica's events, when the config records them.
    events: Option<Arc<EventLog>>,
    /// The WAL of each node that crashes, which its restart replays.
    wals: Vec<Option<PathBuf>>,
    /// Holds the WALs of crashing nodes for the duration of the run.
    _wal_dir: Option<tempfile::TempDir>,
    /// Each node's load generator, if one runs.
    load_generators: Vec<Option<JoinHandle<()>>>,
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
        let committee_size = commit_consumers.len();
        let public_config = PublicReplicaConfig::new_for_tests(committee_size);
        let latency = LatencyModel::default();
        let (network, replicas, _, _) = SimulationState::build_replicas(
            public_config,
            latency,
            None,
            commit_consumers,
            None,
            &vec![None; committee_size],
        )
        .await;
        network.connect_all().await;
        (network, replicas)
    }
}

/// A change to the committee during the run.
enum Action {
    Crash(usize),
    Restart(usize),
}

impl SimulationState {
    /// The private configs of a committee of `committee_size`; deterministic, so a restarting
    /// node gets its own back.
    fn private_configs(committee_size: usize) -> Vec<PrivateReplicaConfig> {
        // The WAL path in the private configs is unused: storage is overridden.
        PrivateReplicaConfig::new_for_benchmarks(&PathBuf::from("simulator"), committee_size)
    }

    /// Start the replica of `authority`, on its WAL at `wal` or in memory.
    async fn start_replica(
        authority: Authority,
        public_config: &PublicReplicaConfig,
        private_config: PrivateReplicaConfig,
        wal: Option<&PathBuf>,
        metrics: Arc<Metrics>,
        network: Network,
        commit_consumer: Option<mpsc::Sender<CommittedSubDag>>,
    ) -> ReplicaHandle<SimulatorContext> {
        let storage = match wal {
            Some(path) => StorageKind::Wal(path.clone()),
            None => StorageKind::Memory,
        };
        let mut builder = ReplicaBuilder::new(authority, public_config.clone(), private_config)
            .with_storage(storage)
            .with_simulated_crypto()
            .with_metrics(metrics)
            .with_network(network);
        if let Some(commit_consumer) = commit_consumer {
            builder = builder.with_commit_consumer(commit_consumer);
        }
        builder
            .build()
            .run::<SimulatorContext>()
            .await
            .expect("simulator replica build must not fail")
    }

    /// Build a committee of simulated replicas wired through a [`SimulatedNetwork`]. The
    /// committee is derived from `public_config`; `commit_consumers` holds one optional
    /// consumer per replica, and `wals` the WAL of each replica that keeps one.
    async fn build_replicas(
        public_config: PublicReplicaConfig,
        latency: LatencyModel,
        load_generator: Option<LoadGeneratorConfig>,
        commit_consumers: Vec<Option<mpsc::Sender<CommittedSubDag>>>,
        events: Option<Arc<EventLog>>,
        wals: &[Option<PathBuf>],
    ) -> (
        SimulatedNetwork,
        Vec<ReplicaHandle<SimulatorContext>>,
        Vec<Option<JoinHandle<()>>>,
        Vec<Arc<Metrics>>,
    ) {
        let committee = public_config.committee();
        let committee_size = committee.len();
        assert_eq!(commit_consumers.len(), committee_size);
        let (network, networks) = SimulatedNetwork::new(&committee, latency);

        let mut replicas = Vec::with_capacity(committee_size);
        let mut load_generators = Vec::with_capacity(committee_size);
        let mut metrics_handles = Vec::with_capacity(committee_size);
        let latency_buckets = latency_buckets();
        for (i, ((node_network, private_config), commit_consumer)) in networks
            .into_iter()
            .zip(Self::private_configs(committee_size))
            .zip(commit_consumers)
            .enumerate()
        {
            let metrics =
                Metrics::new_for_test_with_latency_buckets(committee_size, &latency_buckets);
            if let Some(events) = &events {
                metrics.set_event_sink(events.clone());
            }
            metrics_handles.push(metrics.clone());
            let mut handle = Self::start_replica(
                Authority::from(i),
                &public_config,
                private_config,
                wals[i].as_ref(),
                metrics,
                node_network,
                commit_consumer,
            )
            .await;
            load_generators.push(
                load_generator
                    .clone()
                    .map(|config| handle.start_load_generator(config)),
            );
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
        // Nodes that crash keep a WAL, so that their restart replays it.
        let wal_dir = (!config.crashes.is_empty())
            .then(|| tempfile::TempDir::new().expect("a directory for the WALs"));
        let wals: Vec<Option<PathBuf>> = (0..config.committee_size)
            .map(|node| {
                let crashes = config.crashes.iter().any(|crash| crash.node == node);
                let dir = wal_dir.as_ref().filter(|_| crashes)?;
                Some(dir.path().join(format!("wal-{node}")))
            })
            .collect();
        let (network, replicas, load_generators, metrics) = Self::build_replicas(
            public_config.clone(),
            config.latency.clone(),
            config.load_generator.clone(),
            commit_consumers,
            events.clone(),
            &wals,
        )
        .await;
        // Connections are only wired in `apply_topology`, so the shim sees every link.
        let network = network
            .with_equivocating_leaders(
                &config.equivocating_leaders,
                protocol.leader_count.get(),
                protocol.leader_election,
            )
            .with_jitter(config.jitter)
            .with_uplink(config.uplink.clone())
            .with_downlink(config.downlink.clone())
            .with_loss(config.loss.clone())
            .with_tcp(config.tcp.clone());

        let committee_size = config.committee_size;
        Self {
            config,
            public_config,
            network,
            replicas: replicas.into_iter().map(Some).collect(),
            stopped: (0..committee_size).map(|_| None).collect(),
            metrics,
            events,
            wals,
            _wal_dir: wal_dir,
            load_generators,
        }
    }

    /// The crashes and restarts of the config, by time from the start of the run.
    fn actions(&self) -> Vec<(Duration, Action)> {
        let mut actions = Vec::new();
        for crash in &self.config.crashes {
            actions.push((
                Duration::from_secs_f64(crash.at_secs),
                Action::Crash(crash.node),
            ));
            if let Some(after) = crash.restart_after_secs {
                let at = Duration::from_secs_f64(crash.at_secs + after);
                actions.push((at, Action::Restart(crash.node)));
            }
        }
        actions.sort_by_key(|(at, _)| *at);
        actions
    }

    /// Stop `node`, dropping its connections; it keeps what it wrote to its WAL.
    async fn crash(&mut self, node: usize) {
        if let Some(generator) = self.load_generators[node].take() {
            SimulatorContext::abort(&generator);
        }
        let replica = self.replicas[node].take().expect("a crashing node is up");
        self.stopped[node] = Some(replica.shutdown().await.into_storage());
    }

    /// Restart `node` from its WAL and connect it to the peers the topology links it to.
    async fn restart(&mut self, node: usize) {
        self.stopped[node] = None;
        let private_config = Self::private_configs(self.config.committee_size)
            .into_iter()
            .nth(node)
            .expect("the node is in the committee");
        let network = self.network.renew(node);
        let mut replica = Self::start_replica(
            Authority::from(node),
            &self.public_config,
            private_config,
            self.wals[node].as_ref(),
            self.metrics[node].clone(),
            network,
            None,
        )
        .await;
        if let Some(config) = self.config.load_generator.clone() {
            self.load_generators[node] = Some(replica.start_load_generator(config));
        }
        self.replicas[node] = Some(replica);
        let topology = &self.config.topology;
        self.network
            .connect_node(node, |a, b| topology.links(a, b))
            .await;
    }

    /// Run for the configured duration, crashing and restarting nodes as configured, and
    /// snapshotting every replica's metrics every `sample_interval_secs` and at the end, when
    /// it is set.
    async fn run_and_sample(&mut self) -> Vec<MetricsSample> {
        // Register the end-of-run timer first, so that neither sampling nor crashes reorder it
        // against replica events due at the same time.
        let mut end = pin!(SimulatorContext::sleep(self.config.duration()));
        let start = SimulatorContext::time();
        let interval = self
            .config
            .sample_interval_secs
            .map(|interval| Duration::from_secs(interval.get()));
        let mut actions = self.actions().into_iter().peekable();
        let mut samples = Vec::new();
        let mut next_sample = interval;
        loop {
            let next_action = actions.peek().map(|(at, _)| *at);
            let Some(next) = [next_sample, next_action].into_iter().flatten().min() else {
                (&mut end).await;
                break;
            };
            let elapsed = SimulatorContext::time() - start;
            // Biased: at a tie with the end of the run, take the final sample only once.
            select! {
                biased;
                _ = &mut end => break,
                _ = SimulatorContext::sleep(next.saturating_sub(elapsed)) => {}
            }
            while let Some((at, _)) = actions.peek()
                && *at <= next
            {
                match actions.next().expect("peeked").1 {
                    Action::Crash(node) => self.crash(node).await,
                    Action::Restart(node) => self.restart(node).await,
                }
            }
            if next_sample == Some(next) {
                samples.push(self.sample(next));
                next_sample = interval.map(|interval| next + interval);
            }
        }
        if interval.is_some() {
            samples.push(self.sample(self.config.duration()));
        }
        samples
    }

    /// Snapshot every replica's metrics at `time` into the run.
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
        let topology = &self.config.topology;
        self.network.connect_some(|a, b| topology.links(a, b)).await;
    }

    async fn collect_result(self) -> io::Result<RunResult<SimulationConfig>> {
        let Self {
            config,
            replicas,
            stopped,
            metrics,
            events,
            ..
        } = self;
        let duration = config.duration();
        let running: Vec<Option<Syncer<SimulatorContext, Committer>>> = futures::future::join_all(
            replicas
                .into_iter()
                .map(|replica| async move { Some(replica?.shutdown().await) }),
        )
        .await;
        let storages: Vec<Storage> = running
            .into_iter()
            .zip(stopped)
            .map(|(running, stopped)| {
                running
                    .map(Syncer::into_storage)
                    .or(stopped)
                    .expect("every node ran")
            })
            .collect();
        let metrics: Vec<_> = metrics.iter().map(|metrics| metrics.collect()).collect();

        let events = events.map(|log| log.take()).unwrap_or_default();
        Ok(
            RunResult::new(metrics, storages, config, duration, RunKind::Simulation)
                .with_events(events),
        )
    }
}
