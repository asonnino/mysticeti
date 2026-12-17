// Copyright (c) Mysten Labs, Inc.
// SPDX-License-Identifier: Apache-2.0

use std::{
    net::{IpAddr, Ipv4Addr, SocketAddr},
    sync::{Arc, atomic::AtomicU64},
};

use ::prometheus::Registry;
use consensus::{
    committer::Committer,
    protocol::{DEFAULT_LEADER_ROUND_TIMEOUT, DEFAULT_QUORUM_ROUND_TIMEOUT},
};
use dag::{
    authority::Authority,
    block::transaction::Transaction,
    consensus::CommittedSubDag,
    context::Ctx,
    core::{
        Core,
        block_handler::{CommitHandler, RealBlockHandler},
        syncer::Syncer,
    },
    crypto::CryptoEngine,
    metrics::Metrics,
    storage::Storage,
    sync::{
        net_sync::{NetworkSyncer, QuorumTimeoutRounds, RoundTimeouts},
        network::Network,
    },
};
use eyre::{Context, Result, eyre};
use tokio::sync::mpsc;

use crate::{
    builder::StorageKind,
    client::TransactionClient,
    config::{LoadGeneratorConfig, PrivateReplicaConfig, PublicReplicaConfig},
    generator::TransactionGenerator,
};

/// A replica whose configuration is finalized and ready to run. No tokio work has happened yet;
/// all materialization (storage, metrics, network) is deferred to [`Replica::run`].
///
/// Fields are crate-private; construct via [`crate::builder::ReplicaBuilder`].
pub struct Replica {
    pub(crate) authority: Authority,
    pub(crate) public_config: PublicReplicaConfig,
    pub(crate) private_config: PrivateReplicaConfig,
    pub(crate) storage: StorageKind,
    pub(crate) crypto_disabled: bool,
    pub(crate) metrics: Option<Arc<Metrics>>,
    pub(crate) network: Option<Network>,
    pub(crate) registry: Registry,
    pub(crate) commit_consumer: Option<mpsc::Sender<CommittedSubDag>>,
    pub(crate) period_cell: Option<Arc<AtomicU64>>,
}

impl Replica {
    /// Start the replica under the given execution context. Opens storage, materializes metrics
    /// and network defaults (tokio-only unless pre-injected via the builder), builds the block
    /// handler, committer, core, and network syncer.
    #[tracing::instrument(skip_all, fields(authority = %self.authority))]
    pub async fn run<C: Ctx>(self) -> Result<ReplicaHandle<C>> {
        let Self {
            authority,
            public_config,
            private_config,
            storage: storage_kind,
            crypto_disabled,
            metrics: metrics_override,
            network: network_override,
            registry,
            commit_consumer,
            period_cell: period_cell_override,
        } = self;

        let committee = public_config.committee();
        let parameters = &public_config.parameters;

        // Metrics: injected or freshly built against our registry.
        let metrics =
            metrics_override.unwrap_or_else(|| Metrics::new(&registry, committee.len(), None));

        // Storage.
        let (storage, recovered) = match storage_kind {
            StorageKind::Wal(path) => Storage::open(authority, &path, metrics.clone(), &committee)
                .wrap_err("Failed to open replica storage")?,
            StorageKind::Ephemeral => Storage::ephemeral(authority, metrics.clone(), &committee),
        };

        // Crypto: disabled if the caller asked for it (simulator mode) or if the chosen protocol
        // is authentication-free (e.g. a CFT variant). Otherwise use the keypair from the private
        // config.
        let protocol = parameters
            .consensus
            .to_protocol(&committee)
            .wrap_err("Invalid consensus protocol configuration")?;
        if let Some(schedule) = protocol.steelhead {
            // The period trace: 0 encodes an infinite period (pure sync rule).
            metrics.set_steelhead_period(schedule.period.map(|p| p.get()).unwrap_or(0));
        }
        // The period cell backs the round-timeout classification for every
        // Steelhead config; adaptive committers publish period updates into
        // it (static configs never write it, 0 encodes an infinite period).
        // An injected cell (simulator) lets outside observers read it too.
        let adaptive = protocol.steelhead.and_then(|schedule| schedule.adaptive);
        let period_cell = protocol.steelhead.map(|schedule| {
            period_cell_override.clone().unwrap_or_else(|| {
                Arc::new(AtomicU64::new(
                    schedule.period.map(|period| period.get()).unwrap_or(0),
                ))
            })
        });
        // The adaptive schedule is in-memory state; a restarted committer would
        // rebuild it as [(0, max_period)] and diverge from peers that lived
        // through updates. Until the schedule is reconstructed deterministically
        // from the stored commit sequence (which GC preserves), reject restarts
        // that recovered past the first update trigger.
        if let (Some(config), Some(leader)) = (adaptive, recovered.last_committed_leader)
            && leader.round() > config.interval
        {
            return Err(eyre!(
                "Adaptive Steelhead cannot recover storage committed past round {} \
                (recovered leader at round {}): the period schedule would be lost",
                config.interval,
                leader.round(),
            ));
        }
        if let Some(leader) = parameters.fixed_leader
            && (protocol.leader_count.get() != 1 || leader.index() >= committee.len())
        {
            return Err(eyre!(
                "A fixed leader needs one leader per round and a committee member (got {leader})"
            ));
        }
        let crypto = if crypto_disabled || !protocol.require_crypto {
            CryptoEngine::disabled()
        } else {
            CryptoEngine::enabled(private_config.keypair)
        };

        // Network: user-provided, or bind TCP.
        let network = match network_override {
            Some(network) => network,
            None => {
                let mut binding_address = public_config
                    .network_address(authority)
                    .ok_or_else(|| eyre!("No network address for authority {authority}"))?;
                binding_address.set_ip(IpAddr::V4(Ipv4Addr::UNSPECIFIED));
                let addresses: Vec<SocketAddr> = public_config.all_network_addresses().collect();
                Network::load(&addresses, authority, binding_address, metrics.clone()).await
            }
        };

        // DAG and consensus machinery.
        let (block_handler, transaction_sender) = RealBlockHandler::<C>::new(metrics.clone());
        let commit_handler =
            CommitHandler::new(block_handler.transaction_time.clone(), metrics.clone());

        let round_timeouts = RoundTimeouts {
            leader: parameters
                .dag
                .round_timeout
                .unwrap_or(DEFAULT_LEADER_ROUND_TIMEOUT),
            // An explicit `round_timeout` override without a separate quorum
            // override applies to both caps, preserving pre-split configs.
            quorum: parameters
                .dag
                .quorum_round_timeout
                .or(parameters.dag.round_timeout)
                .unwrap_or(DEFAULT_QUORUM_ROUND_TIMEOUT),
            quorum_rounds: match (&period_cell, protocol.steelhead) {
                (Some(cell), Some(schedule)) => QuorumTimeoutRounds::Modal {
                    period: cell.clone(),
                    canary: schedule.canary,
                },
                _ => protocol.quorum_timeout_rounds(),
            },
        };
        let enable_synchronizer = parameters.dag.enable_synchronizer;
        let fsync = parameters.dag.fsync;
        let mut committer =
            Committer::new(committee.clone(), storage.block_reader().clone(), protocol)
                .with_metrics(metrics.clone());
        if let Some(cell) = period_cell {
            committer = committer.with_period_cell(cell);
        }
        if let Some(leader) = parameters.fixed_leader {
            committer = committer.with_fixed_leader(leader);
        }
        let core = Core::open(
            block_handler,
            authority,
            committee,
            metrics.clone(),
            storage,
            recovered,
            fsync,
            committer,
            crypto,
        );
        let network_synchronizer = NetworkSyncer::start(
            network,
            core,
            round_timeouts,
            enable_synchronizer,
            commit_handler,
            metrics.clone(),
            commit_consumer,
        );

        Ok(ReplicaHandle {
            authority,
            public_config,
            network_synchronizer,
            metrics,
            transaction_client: TransactionClient::new(transaction_sender),
        })
    }
}

#[cfg(any(test, feature = "test-utils"))]
impl Replica {
    /// A local committee with ephemeral storage and per-replica test metrics; the commit
    /// consumer, if any, is attached to replica 0. Nothing is started: run each replica
    /// via [`Replica::run`]. Concurrent tests must pass distinct `port_offset`s.
    pub fn new_committee_for_test(
        committee_size: usize,
        port_offset: u16,
        mut commit_consumer: Option<mpsc::Sender<CommittedSubDag>>,
    ) -> (Vec<Self>, Vec<Arc<Metrics>>) {
        let public_config =
            PublicReplicaConfig::new_for_tests(committee_size).with_port_offset(port_offset);
        // Storage is ephemeral, so the WAL path in the private configs is unused.
        let private_configs = PrivateReplicaConfig::new_for_benchmarks(
            &std::path::PathBuf::from("test"),
            committee_size,
        );

        let mut replicas = Vec::with_capacity(committee_size);
        let mut metrics = Vec::with_capacity(committee_size);
        for (i, private_config) in private_configs.into_iter().enumerate() {
            let replica_metrics = Metrics::new_for_test(committee_size);
            metrics.push(replica_metrics.clone());
            let mut builder = crate::builder::ReplicaBuilder::new(
                Authority::from(i),
                public_config.clone(),
                private_config,
            )
            .with_storage(StorageKind::Ephemeral)
            .with_metrics(replica_metrics);
            if let Some(commit_consumer) = commit_consumer.take() {
                builder = builder.with_commit_consumer(commit_consumer);
            }
            replicas.push(builder.build());
        }
        (replicas, metrics)
    }
}

/// A running replica. Generic over the execution context.
pub struct ReplicaHandle<C: Ctx> {
    authority: Authority,
    public_config: PublicReplicaConfig,
    network_synchronizer: NetworkSyncer<C, Committer>,
    metrics: Arc<Metrics>,
    /// Client over the channel for submitting transactions to the block handler.
    transaction_client: TransactionClient,
}

impl<C: Ctx> ReplicaHandle<C> {
    pub fn authority(&self) -> Authority {
        self.authority
    }

    /// Shut down the replica and return the inner `Syncer` for inspection (commit history,
    /// metrics, etc.).
    pub async fn shutdown(self) -> Syncer<C, Committer> {
        self.network_synchronizer.shutdown().await
    }

    /// Start the built-in load generator. Transactions from the generator and from
    /// [`ReplicaHandle::submit`] share the same channel and are interleaved.
    pub fn start_load_generator(&mut self, config: LoadGeneratorConfig) -> C::JoinHandle<()> {
        TransactionGenerator::start::<C>(
            self.transaction_client.clone(),
            self.authority,
            config,
            self.public_config.parameters.dag.max_block_size,
            self.metrics.clone(),
        )
    }

    /// Submit transactions externally. See [`TransactionClient::submit`] for the simulation
    /// caveat.
    pub async fn submit(&self, transactions: Vec<Transaction>) -> Result<()> {
        self.transaction_client.submit(transactions).await
    }

    /// A cloneable client for submitting transactions; outlives borrows of the handle.
    pub fn transaction_client(&self) -> TransactionClient {
        self.transaction_client.clone()
    }

    /// Wait for the replica to finish.
    pub async fn await_completion(self) -> Result<()> {
        self.network_synchronizer
            .await_completion()
            .await
            .map_err(|error| eyre!("Replica {} crashed: {error:?}", self.authority))
    }
}
