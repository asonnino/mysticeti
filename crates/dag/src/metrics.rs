// Copyright (c) Mysten Labs, Inc.
// SPDX-License-Identifier: Apache-2.0

mod aggregate;
mod coarse;
mod histogram;
mod names;
mod precise;
mod snapshot;
mod timers;

use std::{
    net::SocketAddr,
    sync::{Arc, OnceLock},
    time::Duration,
};

use ::prometheus::Registry;
use tabled::{Table, Tabled};
use tokio::time::Instant;

pub use self::aggregate::SnapshotAggregate;
pub use self::names::{
    BENCHMARK_DURATION, BLOCK_LATENCY_S, BLOCK_LATENCY_SQUARED_S, BLOCK_SYNC_REQUESTS_SENT,
    BlockKind, COMMITTED_LEADERS_TOTAL, LABEL_AUTHORITY, LATENCY_S, LATENCY_SQUARED_S,
    LEADER_TIMEOUT_TOTAL, MESSAGE_BYTES_SENT_TOTAL, MESSAGES_SENT_TOTAL, MessageKind,
    SyncRequestFulfilled,
};
pub use self::snapshot::MetricsSnapshot;
pub use self::timers::{OwnedUtilizationTimer, UtilizationTimer};
use self::{
    coarse::{CoarseMetrics, LATENCY_SEC_BUCKETS},
    precise::PreciseMetrics,
};
use crate::{
    authority::Authority,
    consensus::{DirectCommitPath, IndirectCommitPath, LeaderStatus},
    events::{Event, EventSink},
    sync::network::NetworkMessage,
};

pub struct Metrics {
    coarse: CoarseMetrics,
    precise: PreciseMetrics,
    registry: Registry,
    /// Receives the node's events when set; see [`Metrics::set_event_sink`].
    events: OnceLock<Arc<dyn EventSink>>,
}

impl Metrics {
    /// Create metrics and start the background reporter. The registry clone is retained
    /// so [`Metrics::collect`] can produce a snapshot at any time (heartbeats during a
    /// run, final summary at shutdown). The precise metrics are flushed periodically by
    /// the background reporter, so a snapshot may lag by up to `report_interval`.
    pub fn new(
        registry: &Registry,
        committee_size: usize,
        report_interval: Option<Duration>,
    ) -> Arc<Self> {
        let coarse = CoarseMetrics::new(registry, committee_size, LATENCY_SEC_BUCKETS);
        let precise = PreciseMetrics::spawn(registry, committee_size, report_interval);
        Arc::new(Self {
            coarse,
            precise,
            registry: registry.clone(),
            events: OnceLock::new(),
        })
    }

    /// Create metrics for tests. Owns a private registry; [`Metrics::collect`] flushes
    /// the precise channels synchronously before gathering, so snapshots are always
    /// up-to-date.
    pub fn new_for_test(committee_size: usize) -> Arc<Self> {
        Self::new_for_test_with_latency_buckets(committee_size, LATENCY_SEC_BUCKETS)
    }

    /// Like [`Metrics::new_for_test`], with custom upper bounds (s) for the latency histograms.
    pub fn new_for_test_with_latency_buckets(
        committee_size: usize,
        latency_buckets: &[f64],
    ) -> Arc<Self> {
        let registry = Registry::new();
        let coarse = CoarseMetrics::new(&registry, committee_size, latency_buckets);
        let precise = PreciseMetrics::new_for_test(&registry, committee_size);
        Arc::new(Self {
            coarse,
            precise,
            registry,
            events: OnceLock::new(),
        })
    }
}

impl Metrics {
    /// Send this node's events to `sink` from now on. Only the first sink set is kept.
    pub fn set_event_sink(&self, sink: Arc<dyn EventSink>) {
        let _ = self.events.set(sink);
    }

    /// Record the event `make` builds, if a sink is set; `make` is not called otherwise.
    pub fn record_event(&self, make: impl FnOnce() -> Event) {
        if let Some(sink) = self.events.get() {
            sink.record(make());
        }
    }

    /// Count `message`, sent for `kind`, and its bytes: its encoding and a 4 B length frame.
    pub fn observe_message_sent(&self, kind: MessageKind, message: &NetworkMessage) {
        let index = kind as usize;
        // Symbols by their wire size: a virtual payload is not computed to be counted.
        let bytes = match message {
            NetworkMessage::Symbols(symbols, _) => {
                symbols.iter().map(|s| s.wire_bytes() as u64).sum::<u64>() + 16
            }
            _ => bincode::serialized_size(message).unwrap_or(0),
        } + 4;
        self.coarse.messages_sent[index].inc();
        self.coarse.message_bytes_sent[index].inc_by(bytes);
    }

    pub fn inc_leader_timeout(&self) {
        self.coarse.leader_timeout_total.inc();
    }

    /// One own block excluded, with `transactions` proposed again.
    pub fn inc_excluded(&self, transactions: u64) {
        self.coarse.excluded_blocks_total.inc();
        self.coarse
            .reproposed_transactions_total
            .inc_by(transactions);
    }

    /// `count` fragments decoded from coded symbols.
    pub fn inc_decoded_fragments(&self, count: u64) {
        self.coarse.decoded_fragments_total.inc_by(count);
    }

    /// One UDP packet `event`: `sent`, `received`, `dropped` or `failed`.
    pub fn inc_udp_packets(&self, event: &str) {
        self.coarse
            .udp_packets_total
            .with_label_values(&[event])
            .inc();
    }

    pub fn inc_core_lock_enqueued(&self) {
        self.coarse.core_lock_enqueued.inc();
    }

    pub fn inc_core_lock_dequeued(&self) {
        self.coarse.core_lock_dequeued.inc();
    }

    pub fn inc_block_store_entries(&self) {
        self.coarse.block_store_entries.inc();
    }

    pub fn inc_block_store_entries_by(&self, n: u64) {
        self.coarse.block_store_entries.inc_by(n);
    }

    pub fn inc_block_store_loaded_blocks(&self) {
        self.coarse.block_store_loaded_blocks.inc();
    }

    pub fn inc_block_store_unloaded_blocks_by(&self, n: u64) {
        self.coarse.block_store_unloaded_blocks.inc_by(n);
    }

    pub fn inc_submitted_transactions(&self, n: u64) {
        self.coarse.submitted_transactions.inc_by(n);
    }

    pub fn inc_benchmark_duration_by(&self, delta: u64) {
        self.coarse.benchmark_duration.inc_by(delta);
    }

    pub fn set_wal_mappings(&self, value: i64) {
        self.coarse.wal_mappings.set(value);
    }

    pub fn benchmark_duration_secs(&self) -> u64 {
        self.coarse.benchmark_duration.get()
    }

    pub fn observe_transaction_committed_latency(&self, d: Duration) {
        self.precise.observe_transaction_committed_latency(d);
    }

    pub fn observe_proposed_block_size_bytes(&self, size: usize) {
        self.precise.observe_proposed_block_size_bytes(size);
    }

    pub fn observe_proposed_block_transaction_count(&self, count: usize) {
        self.precise.observe_proposed_block_transaction_count(count);
    }

    pub fn observe_proposed_block_vote_count(&self, count: usize) {
        self.precise.observe_proposed_block_vote_count(count);
    }

    /// Record a committed transaction's submission-to-commit latency (s) and its square.
    pub fn observe_transaction_latency_s(&self, value: f64) {
        self.coarse.transaction_latency.observe(value);
    }

    /// Record a committed block's proposal-to-commit latency (s) and its square.
    pub fn observe_block_latency_s(&self, kind: BlockKind, value: f64) {
        match kind {
            BlockKind::Leader => self.coarse.leader_block_latency.observe(value),
            BlockKind::NonLeader => self.coarse.non_leader_block_latency.observe(value),
        }
    }

    pub fn observe_inter_block_latency_s(&self, value: f64) {
        self.coarse.inter_block_latency_s.observe(value);
    }

    /// Record a decided leader on `committed_leaders_total`, labelled by the decision path.
    /// Silent no-op on `LeaderStatus::Undecided`.
    pub fn inc_decided_leaders(&self, status: &LeaderStatus) {
        let authority = status.authority();
        let Some(counters) = self.coarse.committed_leaders.get(authority.index()) else {
            debug_assert!(false, "committed leaders metric missing for {authority}");
            tracing::warn!("Committed leaders metric missing for {authority}");
            return;
        };
        let counter = match status {
            LeaderStatus::DirectCommit(_, DirectCommitPath::Fast) => &counters.fast_commit,
            LeaderStatus::DirectCommit(_, DirectCommitPath::Slow) => &counters.slow_commit,
            LeaderStatus::IndirectCommit(_, IndirectCommitPath::Certificate) => {
                &counters.indirect_commit_certificate
            }
            LeaderStatus::IndirectCommit(_, IndirectCommitPath::WeakQuorum) => {
                &counters.indirect_commit_weak
            }
            LeaderStatus::DirectSkip(..) => &counters.direct_skip,
            LeaderStatus::IndirectSkip(..) => &counters.indirect_skip,
            LeaderStatus::Undecided(..) => return,
        };
        counter.inc();
    }

    pub fn set_missing_blocks(&self, authority: Authority, value: i64) {
        let label = authority.to_string();
        self.coarse
            .missing_blocks
            .with_label_values(&[&label])
            .set(value);
    }

    pub fn inc_block_sync_requests_sent(&self, authority: Authority) {
        let label = authority.to_string();
        self.coarse
            .block_sync_requests_sent
            .with_label_values(&[&label])
            .inc();
    }

    pub fn inc_block_sync_requests_received(
        &self,
        authority: Authority,
        fulfilled: SyncRequestFulfilled,
    ) {
        let label = authority.to_string();
        self.coarse
            .block_sync_requests_received
            .with_label_values(&[label.as_str(), fulfilled.as_label()])
            .inc();
    }

    pub fn observe_connection_latency(&self, peer: usize, d: Duration) {
        self.precise.observe_connection_latency(peer, d);
    }

    pub fn core_lock_utilization_timer(&self) -> UtilizationTimer<'_> {
        UtilizationTimer {
            metric: &self.coarse.core_lock_util,
            start: Instant::now(),
        }
    }

    pub fn block_store_cleanup_utilization_timer(&self) -> UtilizationTimer<'_> {
        UtilizationTimer {
            metric: &self.coarse.block_store_cleanup_util,
            start: Instant::now(),
        }
    }

    pub fn block_handler_cleanup_utilization_timer(&self) -> UtilizationTimer<'_> {
        UtilizationTimer {
            metric: &self.coarse.block_handler_cleanup_util,
            start: Instant::now(),
        }
    }

    pub fn utilization_timer(&self, label: &str) -> OwnedUtilizationTimer {
        OwnedUtilizationTimer {
            metric: self.coarse.utilization_timer.with_label_values(&[label]),
            start: Instant::now(),
        }
    }

    /// Flush precise metrics to Prometheus gauges (in test mode only — see below) and
    /// return a snapshot of all gathered metrics.
    ///
    /// Expensive: `Registry::gather()` allocates many small structs (one `MetricFamily`
    /// per metric, one `Metric` per series, plus label-pair storage), so it's well into
    /// "do not call when performance are critical" territory.
    ///
    /// In normal running mode (`Metrics::new`) the precise reporter runs as a background
    /// task that flushes periodically, so a snapshot here may lag by up to the
    /// `report_interval` passed to the constructor.
    pub fn collect(&self) -> MetricsSnapshot {
        self.precise.flush();
        MetricsSnapshot::new(self.registry.gather())
    }

    /// Abort the background reporter and drop all observers.
    /// Consumes self to prevent use after shutdown.
    pub fn shutdown(self) {
        self.precise.shutdown();
    }
}

pub fn print_network_address_table(addresses: &[SocketAddr]) {
    let table: Vec<_> = addresses
        .iter()
        .enumerate()
        .map(|(peer, address)| NetworkAddressTable {
            peer: Authority::from(peer).to_string(),
            address: address.to_string(),
        })
        .collect();
    tracing::info!("Network address table:\n{}", Table::new(table));
}

#[derive(Tabled)]
struct NetworkAddressTable {
    peer: String,
    address: String,
}

#[cfg(test)]
mod test {
    use std::time::Duration;

    use super::{Authority, BlockKind, Metrics};
    use crate::consensus::LeaderStatus;
    use crate::metrics::names::{
        BLOCK_LATENCY_SQUARED_S, COMMIT_TYPE_DIRECT_SKIP, COMMIT_TYPE_INDIRECT_SKIP,
        COMMITTED_LEADERS_TOTAL, LABEL_AUTHORITY, LABEL_COMMIT_TYPE, LABEL_KIND,
    };

    #[test]
    fn new_for_test_collect_roundtrip() {
        let metrics = Metrics::new_for_test(4);
        metrics.inc_block_store_entries();
        metrics.inc_block_store_entries();
        metrics.inc_submitted_transactions(100);
        let snapshot = metrics.collect();
        assert_eq!(snapshot.scalar_value("block_store_entries", &[]), 2.0);
        assert_eq!(snapshot.scalar_value("submitted_transactions", &[]), 100.0);
    }

    #[test]
    fn benchmark_duration_secs() {
        let metrics = Metrics::new_for_test(4);
        metrics.inc_benchmark_duration_by(10);
        assert_eq!(metrics.benchmark_duration_secs(), 10);
        metrics.inc_benchmark_duration_by(5);
        assert_eq!(metrics.benchmark_duration_secs(), 15);
    }

    #[test]
    fn labeled_metrics_roundtrip() {
        let a = Authority::from(0_usize);
        let b = Authority::from(1_usize);
        let metrics = Metrics::new_for_test(4);
        metrics.inc_decided_leaders(&LeaderStatus::DirectSkip(a, 1));
        metrics.inc_decided_leaders(&LeaderStatus::DirectSkip(a, 2));
        metrics.inc_decided_leaders(&LeaderStatus::IndirectSkip(b, 1));
        metrics.set_missing_blocks(a, 3);
        metrics.inc_block_sync_requests_sent(a);
        let snapshot = metrics.collect();
        let authority_a = a.to_string();
        let authority_b = b.to_string();
        assert_eq!(
            snapshot.scalar_value(
                COMMITTED_LEADERS_TOTAL,
                &[
                    (LABEL_AUTHORITY, &authority_a),
                    (LABEL_COMMIT_TYPE, COMMIT_TYPE_DIRECT_SKIP),
                ]
            ),
            2.0
        );
        assert_eq!(
            snapshot.scalar_value(
                COMMITTED_LEADERS_TOTAL,
                &[
                    (LABEL_AUTHORITY, &authority_b),
                    (LABEL_COMMIT_TYPE, COMMIT_TYPE_INDIRECT_SKIP),
                ]
            ),
            1.0
        );
        assert_eq!(
            snapshot.scalar_value("missing_blocks", &[(LABEL_AUTHORITY, &authority_a)]),
            3.0
        );
        assert_eq!(
            snapshot.scalar_value(
                "block_sync_requests_sent",
                &[(LABEL_AUTHORITY, &authority_a)]
            ),
            1.0
        );
        // The per-commit-type accessors sum across leader authorities.
        assert_eq!(snapshot.direct_skips(), 2);
        assert_eq!(snapshot.indirect_skips(), 1);
        assert_eq!(snapshot.direct_commits(), 0);
    }

    #[test]
    fn block_latency_series_are_kept_apart() {
        let metrics = Metrics::new_for_test(4);
        metrics.observe_block_latency_s(BlockKind::Leader, 0.5);
        metrics.observe_block_latency_s(BlockKind::NonLeader, 1.0);
        metrics.observe_block_latency_s(BlockKind::NonLeader, 2.0);
        let snapshot = metrics.collect();
        assert_eq!(
            snapshot.block_latency_sum_and_count(BlockKind::Leader),
            Some((0.5, 1))
        );
        assert_eq!(
            snapshot.block_latency_sum_and_count(BlockKind::NonLeader),
            Some((3.0, 2))
        );
        assert_eq!(
            snapshot.scalar_value(BLOCK_LATENCY_SQUARED_S, &[(LABEL_KIND, "non-leader")]),
            5.0
        );
        assert_eq!(
            snapshot.block_latency_percentile_ms(BlockKind::Leader, 1.0),
            Some(500.0)
        );
    }

    #[test]
    fn observe_precise_metrics() {
        let metrics = Metrics::new_for_test(4);
        for i in 1..=100 {
            metrics.observe_transaction_committed_latency(Duration::from_micros(i));
        }
        let snapshot = metrics.collect();
        let p50 = snapshot.scalar_value("transaction_committed_latency", &[("v", "p50")]);
        assert!(p50 > 0.0, "p50 should be populated after flush");
    }

    #[test]
    fn set_gauges_roundtrip() {
        let metrics = Metrics::new_for_test(4);
        metrics.set_wal_mappings(42);
        let snapshot = metrics.collect();
        assert_eq!(snapshot.scalar_value("wal_mappings", &[]), 42.0);
    }

    #[test]
    fn production_collect_returns_snapshot_via_external_registry() {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let _guard = runtime.enter();
        let registry = prometheus::Registry::new();
        let metrics = Metrics::new(&registry, 4, None);
        metrics.set_wal_mappings(7);
        let snapshot = metrics.collect();
        assert_eq!(snapshot.scalar_value("wal_mappings", &[]), 7.0);
    }
}
