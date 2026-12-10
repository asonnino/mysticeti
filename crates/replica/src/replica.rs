// Copyright (c) Mysten Labs, Inc.
// SPDX-License-Identifier: Apache-2.0

use std::{
    net::{IpAddr, Ipv4Addr, SocketAddr},
    sync::Arc,
};

use ::prometheus::Registry;
use consensus::committer::Committer;
use dag::{
    authority::Authority,
    block::transaction::Transaction,
    consensus::{CommittedSubDag, Linearizer},
    context::Ctx,
    core::{
        Core,
        block_handler::{CommitHandler, RealBlockHandler},
        syncer::Syncer,
    },
    crypto::CryptoEngine,
    metrics::Metrics,
    storage::Storage,
    sync::{net_sync::NetworkSyncer, network::Network},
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
    pub(crate) simulated_crypto: bool,
    pub(crate) metrics: Option<Arc<Metrics>>,
    pub(crate) network: Option<Network>,
    pub(crate) registry: Registry,
    pub(crate) commit_consumer: Option<mpsc::Sender<CommittedSubDag>>,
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
            simulated_crypto,
            metrics: metrics_override,
            network: network_override,
            registry,
            commit_consumer,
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
            StorageKind::Memory => Storage::in_memory(authority, metrics.clone(), &committee),
        };

        // Crypto: disabled if the caller asked for it (simulator mode) or if the chosen protocol
        // is authentication-free (e.g. a CFT variant). Otherwise use the keypair from the private
        // config.
        let protocol = parameters
            .consensus
            .to_protocol(&committee)
            .wrap_err("Invalid consensus protocol configuration")?;
        let crypto = if simulated_crypto {
            CryptoEngine::simulated()
        } else if !protocol.require_crypto {
            CryptoEngine::disabled()
        } else {
            CryptoEngine::enabled(private_config.keypair)
        };

        // Network: user-provided, or bind TCP (and UDP, when configured).
        let network = match network_override {
            Some(network) => network,
            None => {
                if parameters
                    .dag
                    .sync
                    .coding
                    .as_ref()
                    .is_some_and(|coding| coding.virtual_payload)
                {
                    return Err(eyre!("coding.virtual_payload works only in the simulator"));
                }
                let mut binding_address = public_config
                    .network_address(authority)
                    .ok_or_else(|| eyre!("No network address for authority {authority}"))?;
                binding_address.set_ip(IpAddr::V4(Ipv4Addr::UNSPECIFIED));
                let addresses: Vec<SocketAddr> = public_config.all_network_addresses().collect();
                Network::load(
                    &addresses,
                    authority,
                    binding_address,
                    metrics.clone(),
                    parameters.dag.udp.clone(),
                )
                .await
            }
        };

        // DAG and consensus machinery.
        let (block_handler, transaction_sender) = RealBlockHandler::<C>::new(metrics.clone());
        let mut linearizer = Linearizer::new();
        if let dag::config::Design::Kpartial { depth, output, .. } = parameters.dag.design {
            linearizer.set_kpartial(
                depth,
                output.unwrap_or(depth),
                committee.validity_threshold(protocol.quorum_threshold),
                committee.clone(),
            );
        }
        let commit_handler = CommitHandler::new(
            block_handler.transaction_time.clone(),
            metrics.clone(),
            linearizer,
        );

        let round_timeout = parameters
            .dag
            .round_timeout
            .unwrap_or_else(|| protocol.default_round_timeout());
        let enable_synchronizer = parameters.dag.enable_synchronizer;
        let fsync = parameters.dag.fsync;
        let mut committer =
            Committer::new(committee.clone(), storage.block_reader().clone(), protocol);
        if let dag::config::Design::Kpartial { depth, .. } = parameters.dag.design {
            committer = committer.with_kpartial(depth);
        }
        let mut core = Core::open(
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
        core.configure(&parameters.dag);
        let network_synchronizer = NetworkSyncer::start(
            network,
            core,
            round_timeout,
            enable_synchronizer,
            parameters.dag.sync.clone(),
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
