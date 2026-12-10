// Copyright (c) Mysten Labs, Inc.
// SPDX-License-Identifier: Apache-2.0

use std::time::Duration;

use prometheus::{
    Encoder, TextEncoder,
    proto::{Metric, MetricFamily},
};

use super::names::{
    BLOCK_LATENCY_S, BlockKind, COMMIT_TYPE_DIRECT_SKIP, COMMIT_TYPE_FAST_COMMIT,
    COMMIT_TYPE_INDIRECT_COMMIT_CERTIFICATE, COMMIT_TYPE_INDIRECT_COMMIT_WEAK,
    COMMIT_TYPE_INDIRECT_SKIP, COMMIT_TYPE_SLOW_COMMIT, COMMITTED_LEADERS_TOTAL, LABEL_AUTHORITY,
    LABEL_COMMIT_TYPE, LABEL_KIND, LATENCY_S, LEADER_TIMEOUT_TOTAL, MESSAGE_BYTES_SENT_TOTAL,
    MessageKind,
};
use crate::authority::Authority;

/// Every value of the `commit_type` label: the decision paths partition the decided slots.
const COMMIT_TYPES: [&str; 6] = [
    COMMIT_TYPE_FAST_COMMIT,
    COMMIT_TYPE_SLOW_COMMIT,
    COMMIT_TYPE_INDIRECT_COMMIT_CERTIFICATE,
    COMMIT_TYPE_INDIRECT_COMMIT_WEAK,
    COMMIT_TYPE_DIRECT_SKIP,
    COMMIT_TYPE_INDIRECT_SKIP,
];

/// A point-in-time snapshot of all metrics from a Prometheus
/// registry. Tooling-only (local testbed, simulator, tests): a deployed validator serves the
/// registry over its Prometheus endpoint and never takes a snapshot.
#[derive(Debug)]
pub struct MetricsSnapshot {
    families: Vec<MetricFamily>,
}

impl MetricsSnapshot {
    pub(super) fn new(families: Vec<MetricFamily>) -> Self {
        Self { families }
    }

    /// Bytes of the messages of `kind` this replica sent, with their length frames.
    pub fn message_bytes_sent(&self, kind: MessageKind) -> u64 {
        self.scalar_value(MESSAGE_BYTES_SENT_TOTAL, &[(LABEL_KIND, kind.as_label())]) as u64
    }

    /// The value of the unlabelled counter or gauge `name`, for tests.
    pub fn scalar_for_test(&self, name: &str) -> u64 {
        self.scalar_value(name, &[]) as u64
    }

    /// Number of leader timeouts observed by this replica.
    pub fn leader_timeouts(&self) -> u64 {
        self.scalar_value(LEADER_TIMEOUT_TOTAL, &[]) as u64
    }

    /// Percentile `p` (in `0.0..=1.0`) of this replica's committed-transaction latency
    /// histogram, in milliseconds. Returns `None` when the histogram is absent or empty.
    pub fn transaction_latency_percentile_ms(&self, p: f64) -> Option<f64> {
        self.histogram_percentile(LATENCY_S, &[], p)
            .map(|seconds| seconds * 1000.0)
    }

    /// Percentile `p` of this replica's proposal-to-commit latency for blocks of `kind`, in
    /// milliseconds. `None` when the histogram is absent or empty.
    pub fn block_latency_percentile_ms(&self, kind: BlockKind, p: f64) -> Option<f64> {
        self.histogram_percentile(BLOCK_LATENCY_S, &[(LABEL_KIND, kind.as_label())], p)
            .map(|seconds| seconds * 1000.0)
    }

    /// Sample sum (s) and count of the proposal-to-commit latency for blocks of `kind`.
    pub fn block_latency_sum_and_count(&self, kind: BlockKind) -> Option<(f64, u64)> {
        self.histogram_sum_and_count(BLOCK_LATENCY_S, &[(LABEL_KIND, kind.as_label())])
    }

    /// Total committed transactions observed by this replica, taken from the
    /// `latency_s` histogram sample-count (one observation per committed
    /// transaction). `0` when the histogram is absent or empty.
    pub fn total_committed_transactions(&self) -> u64 {
        self.histogram_sum_and_count(LATENCY_S, &[])
            .map(|(_, count)| count)
            .unwrap_or(0)
    }

    /// This replica's committed-transaction rate (TPS) over `duration`.
    /// `None` when `duration` is zero.
    pub fn transactions_per_second(&self, duration: Duration) -> Option<f64> {
        if duration.is_zero() {
            return None;
        }
        Some(self.total_committed_transactions() as f64 / duration.as_secs_f64())
    }

    /// Total committed leaders observed by this replica. Skipped leaders are excluded.
    pub fn total_committed_leaders(&self) -> u64 {
        let Some(family) = self.find_family(COMMITTED_LEADERS_TOTAL) else {
            return 0;
        };
        let mut total = 0.0;
        for metric in family.get_metric() {
            let is_commit = metric.get_label().iter().any(|l| {
                l.name() == LABEL_COMMIT_TYPE
                    && matches!(
                        l.value(),
                        COMMIT_TYPE_FAST_COMMIT
                            | COMMIT_TYPE_SLOW_COMMIT
                            | COMMIT_TYPE_INDIRECT_COMMIT_CERTIFICATE
                            | COMMIT_TYPE_INDIRECT_COMMIT_WEAK,
                    )
            });
            if is_commit && metric.counter.is_some() {
                total += metric.counter.value();
            }
        }
        total as u64
    }

    /// This replica's committed-leader rate (leaders/s) over `duration`.
    /// `None` when `duration` is zero.
    pub fn committed_leaders_per_second(&self, duration: Duration) -> Option<f64> {
        if duration.is_zero() {
            return None;
        }
        Some(self.total_committed_leaders() as f64 / duration.as_secs_f64())
    }

    /// Leaders committed by the direct rule (fast or slow path).
    pub fn direct_commits(&self) -> u64 {
        self.fast_commits() + self.slow_commits()
    }

    /// Leaders committed by the fast path (a quorum of votes at the voting round).
    pub fn fast_commits(&self) -> u64 {
        self.commit_type_total(COMMIT_TYPE_FAST_COMMIT, None)
    }

    /// Leaders committed by the slow path (a quorum of certificates at the decision round).
    pub fn slow_commits(&self) -> u64 {
        self.commit_type_total(COMMIT_TYPE_SLOW_COMMIT, None)
    }

    /// Leaders committed by the indirect rule (either rung).
    pub fn indirect_commits(&self) -> u64 {
        self.indirect_certificate_commits() + self.indirect_weak_commits()
    }

    /// Leaders committed by the indirect rule's certificate rung.
    pub fn indirect_certificate_commits(&self) -> u64 {
        self.commit_type_total(COMMIT_TYPE_INDIRECT_COMMIT_CERTIFICATE, None)
    }

    /// Leaders committed by the indirect rule's weak-quorum rung.
    pub fn indirect_weak_commits(&self) -> u64 {
        self.commit_type_total(COMMIT_TYPE_INDIRECT_COMMIT_WEAK, None)
    }

    /// Leaders skipped by the direct rule (a quorum of blames).
    pub fn direct_skips(&self) -> u64 {
        self.commit_type_total(COMMIT_TYPE_DIRECT_SKIP, None)
    }

    /// Leaders skipped by the indirect rule (via an anchor).
    pub fn indirect_skips(&self) -> u64 {
        self.commit_type_total(COMMIT_TYPE_INDIRECT_SKIP, None)
    }

    /// Slots of `leader` committed by the fast path.
    pub fn fast_commits_of(&self, leader: Authority) -> u64 {
        self.commit_type_total(COMMIT_TYPE_FAST_COMMIT, Some(leader))
    }

    /// Slots of `leader` decided by any rule (committed or skipped).
    pub fn decided_leaders_of(&self, leader: Authority) -> u64 {
        COMMIT_TYPES
            .iter()
            .map(|commit_type| self.commit_type_total(commit_type, Some(leader)))
            .sum()
    }

    /// Total of the `committed_leaders_total` series with the given `commit_type`, restricted
    /// to the slots of `leader` when one is given.
    fn commit_type_total(&self, commit_type: &str, leader: Option<Authority>) -> u64 {
        let Some(family) = self.find_family(COMMITTED_LEADERS_TOTAL) else {
            return 0;
        };
        let leader = leader.map(|leader| leader.to_string());
        let mut total = 0.0;
        for metric in family.get_metric() {
            let labels = metric.get_label();
            let has = |name: &str, value: &str| {
                labels
                    .iter()
                    .any(|label| label.name() == name && label.value() == value)
            };
            let leader_matches = leader
                .as_deref()
                .is_none_or(|leader| has(LABEL_AUTHORITY, leader));
            if has(LABEL_COMMIT_TYPE, commit_type) && leader_matches && metric.counter.is_some() {
                total += metric.counter.value();
            }
        }
        total as u64
    }

    /// Render the snapshot in the Prometheus text exposition format — the same format every
    /// Prometheus scrape endpoint emits, parseable by `promtool`, Prometheus itself, and most
    /// TSDB ingesters.
    pub fn to_prometheus_text(&self) -> String {
        let mut buffer = Vec::new();
        TextEncoder::new()
            .encode(&self.families, &mut buffer)
            .expect("TextEncoder writing to Vec cannot fail");
        String::from_utf8(buffer).expect("prometheus text format is UTF-8")
    }

    /// Read a single scalar value (counter / gauge / untyped) by name + exact label match.
    /// Internal building block for domain-named accessors (`leader_timeouts`, …) and for
    /// tests; the public API intentionally stays domain-named rather than exposing a generic
    /// probe.
    pub(super) fn scalar_value(&self, name: &str, label_values: &[(&str, &str)]) -> f64 {
        let Some(family) = self.find_family(name) else {
            return 0.0;
        };
        for metric in family.get_metric() {
            if !Self::labels_match(metric, label_values) {
                continue;
            }
            if metric.counter.is_some() {
                return metric.counter.value();
            } else if metric.gauge.is_some() {
                return metric.gauge.value();
            } else if metric.untyped.is_some() {
                return metric.untyped.value();
            }
        }
        0.0
    }

    /// Whether `metric` carries exactly the given label pairs (an empty list matches only
    /// unlabelled series).
    fn labels_match(metric: &Metric, label_values: &[(&str, &str)]) -> bool {
        let actual = metric.get_label();
        actual.len() == label_values.len()
            && label_values.iter().all(|(key, value)| {
                actual
                    .iter()
                    .any(|l| l.name() == *key && l.value() == *value)
            })
    }

    /// Percentile `p` (clamped to `[0, 1]`) of a histogram's observations, in the histogram's
    /// native unit. Uses the Prometheus `histogram_quantile` idiom: linear interpolation between
    /// the upper bounds of adjacent buckets. Returns `None` when the histogram is absent or has
    /// zero observations. When the selected bucket is the `+Inf` terminal, falls back to the
    /// previous finite upper bound so the result stays plottable.
    pub(super) fn histogram_percentile(
        &self,
        name: &str,
        label_values: &[(&str, &str)],
        p: f64,
    ) -> Option<f64> {
        let p = p.clamp(0.0, 1.0);
        let family = self.find_family(name)?;
        for metric in family.get_metric() {
            if metric.histogram.is_none() || !Self::labels_match(metric, label_values) {
                continue;
            }
            let histogram = metric.get_histogram();
            let total = histogram.get_sample_count();
            if total == 0 {
                return None;
            }
            let buckets = histogram.get_bucket();
            if buckets.is_empty() {
                return None;
            }
            let target = p * total as f64;
            let mut prev_bound = 0.0_f64;
            let mut prev_count = 0_u64;
            let mut last_finite_bound = 0.0_f64;
            for bucket in buckets {
                let upper = bucket.upper_bound();
                let count = bucket.cumulative_count();
                if count as f64 >= target {
                    let high = if upper.is_finite() {
                        upper
                    } else {
                        last_finite_bound
                    };
                    if count == prev_count {
                        return Some(prev_bound);
                    }
                    let fraction = (target - prev_count as f64) / (count - prev_count) as f64;
                    return Some(prev_bound + fraction * (high - prev_bound));
                }
                if upper.is_finite() {
                    last_finite_bound = upper;
                }
                prev_bound = if upper.is_finite() { upper } else { prev_bound };
                prev_count = count;
            }
            // The `+Inf` bucket's cumulative_count should always equal total, so the
            // `count >= target` branch must fire before falling out of the loop. If we
            // still get here the metric data is malformed — log and treat as unavailable
            // rather than panic in the reporting path.
            tracing::error!(
                "malformed histogram {name:?}: cumulative_count never reaches sample_count"
            );
            return None;
        }
        None
    }

    /// Read a histogram's sample sum and count. Returns `None` when no
    /// matching histogram is found (distinct from a present histogram
    /// with zero observations, which returns `Some((0.0, 0))`).
    pub fn histogram_sum_and_count(
        &self,
        name: &str,
        label_values: &[(&str, &str)],
    ) -> Option<(f64, u64)> {
        let family = self.find_family(name)?;
        for metric in family.get_metric() {
            if metric.histogram.is_none() || !Self::labels_match(metric, label_values) {
                continue;
            }
            let histogram = metric.get_histogram();
            return Some((histogram.get_sample_sum(), histogram.get_sample_count()));
        }
        None
    }

    fn find_family(&self, name: &str) -> Option<&MetricFamily> {
        self.families.iter().find(|f| f.name() == name)
    }
}

#[cfg(test)]
mod test {
    use super::MetricsSnapshot;
    use crate::authority::Authority;
    use crate::metrics::names::{
        COMMIT_TYPE_DIRECT_SKIP, COMMIT_TYPE_FAST_COMMIT, COMMIT_TYPE_INDIRECT_COMMIT_CERTIFICATE,
        COMMIT_TYPE_INDIRECT_COMMIT_WEAK, COMMIT_TYPE_INDIRECT_SKIP, COMMIT_TYPE_SLOW_COMMIT,
    };
    use prometheus::{
        Registry, register_histogram_with_registry, register_int_counter_vec_with_registry,
        register_int_counter_with_registry, register_int_gauge_with_registry,
    };

    fn collect_snapshot(registry: &Registry) -> MetricsSnapshot {
        MetricsSnapshot::new(registry.gather())
    }

    #[test]
    fn counter_lookup() {
        let registry = Registry::new();
        let counter =
            register_int_counter_with_registry!("test_counter", "help", registry).unwrap();
        counter.inc_by(5);
        let snapshot = collect_snapshot(&registry);
        assert_eq!(snapshot.scalar_value("test_counter", &[]), 5.0);
    }

    #[test]
    fn gauge_lookup() {
        let registry = Registry::new();
        let gauge = register_int_gauge_with_registry!("test_gauge", "help", registry).unwrap();
        gauge.set(42);
        let snapshot = collect_snapshot(&registry);
        assert_eq!(snapshot.scalar_value("test_gauge", &[]), 42.0);
    }

    #[test]
    fn labeled_metric_lookup() {
        let registry = Registry::new();
        let counter_vec =
            register_int_counter_vec_with_registry!("request_total", "help", &["method"], registry)
                .unwrap();
        counter_vec.with_label_values(&["GET"]).inc_by(3);
        counter_vec.with_label_values(&["POST"]).inc_by(7);
        let snapshot = collect_snapshot(&registry);
        assert_eq!(
            snapshot.scalar_value("request_total", &[("method", "GET")]),
            3.0
        );
        assert_eq!(
            snapshot.scalar_value("request_total", &[("method", "POST")]),
            7.0
        );
        assert_eq!(
            snapshot.scalar_value("request_total", &[("method", "PUT")]),
            0.0
        );
    }

    #[test]
    fn not_found_returns_zero() {
        let registry = Registry::new();
        let snapshot = collect_snapshot(&registry);
        assert_eq!(snapshot.scalar_value("nonexistent", &[]), 0.0);
    }

    #[test]
    fn committed_leaders_excludes_skips() {
        // Drives `committed_leaders_total` directly so the test doesn't need a `Data<Block>` to
        // construct a `LeaderStatus`. Label values here must match the wire strings that
        // `Metrics::inc_decided_leaders` writes.
        let authority = Authority::from(0_usize).to_string();
        let registry = Registry::new();
        let counter = register_int_counter_vec_with_registry!(
            "committed_leaders_total",
            "help",
            &["authority", "commit_type"],
            registry
        )
        .unwrap();
        for commit_type in [
            COMMIT_TYPE_FAST_COMMIT,
            COMMIT_TYPE_SLOW_COMMIT,
            COMMIT_TYPE_INDIRECT_COMMIT_CERTIFICATE,
            COMMIT_TYPE_INDIRECT_COMMIT_WEAK,
            COMMIT_TYPE_DIRECT_SKIP,
            COMMIT_TYPE_INDIRECT_SKIP,
        ] {
            counter
                .with_label_values(&[authority.as_str(), commit_type])
                .inc();
        }
        let snapshot = collect_snapshot(&registry);
        assert_eq!(snapshot.total_committed_leaders(), 4);
        assert_eq!(snapshot.direct_commits(), 2);
        assert_eq!(snapshot.indirect_commits(), 2);
        assert_eq!(snapshot.fast_commits(), 1);
        assert_eq!(snapshot.indirect_weak_commits(), 1);
    }

    #[test]
    fn histogram_percentile_interpolates_within_bucket() {
        // Buckets ≤0.25, ≤0.5, ≤0.75, ≤1.0, ≤+Inf. 100 obs uniformly spread across each of the
        // first four buckets gives cumulative counts [100, 200, 300, 400, 400]; p50 sits at
        // target=200, exactly the upper edge of the second bucket, so it should return 0.5.
        let registry = Registry::new();
        let histogram = register_histogram_with_registry!(
            "demo_latency_s",
            "help",
            vec![0.25, 0.5, 0.75, 1.0],
            registry
        )
        .unwrap();
        for value in [0.1, 0.3, 0.6, 0.8] {
            for _ in 0..100 {
                histogram.observe(value);
            }
        }
        let snapshot = collect_snapshot(&registry);
        assert_eq!(
            snapshot.histogram_percentile("demo_latency_s", &[], 0.0),
            Some(0.0)
        );
        assert_eq!(
            snapshot.histogram_percentile("demo_latency_s", &[], 0.5),
            Some(0.5)
        );
        // p90 target = 360, lies in the fourth bucket between cumulative 300 and 400 → 0.75 +
        // 0.6 * 0.25 = 0.9.
        let p90 = snapshot
            .histogram_percentile("demo_latency_s", &[], 0.9)
            .unwrap();
        assert!((p90 - 0.9).abs() < 1e-9, "p90 = {p90}");
        // p100: prometheus crate adds an implicit +Inf bucket; fall back to the previous finite
        // edge.
        assert_eq!(
            snapshot.histogram_percentile("demo_latency_s", &[], 1.0),
            Some(1.0)
        );
    }

    #[test]
    fn histogram_percentile_empty_returns_none() {
        let registry = Registry::new();
        let _histogram =
            register_histogram_with_registry!("demo_empty_s", "help", vec![0.25, 0.5], registry)
                .unwrap();
        let snapshot = collect_snapshot(&registry);
        assert_eq!(
            snapshot.histogram_percentile("demo_empty_s", &[], 0.5),
            None
        );
    }

    #[test]
    fn partial_label_mismatch() {
        let registry = Registry::new();
        let counter_vec =
            register_int_counter_vec_with_registry!("label_test", "help", &["a", "b"], registry)
                .unwrap();
        counter_vec.with_label_values(&["x", "y"]).inc();
        let snapshot = collect_snapshot(&registry);
        // Only one label when metric has two → mismatch
        assert_eq!(snapshot.scalar_value("label_test", &[("a", "x")]), 0.0);
        // No labels → mismatch
        assert_eq!(snapshot.scalar_value("label_test", &[]), 0.0);
        // Correct labels → match
        assert_eq!(
            snapshot.scalar_value("label_test", &[("a", "x"), ("b", "y")]),
            1.0
        );
    }

    #[test]
    fn per_leader_commit_types() {
        let registry = Registry::new();
        let counter = register_int_counter_vec_with_registry!(
            "committed_leaders_total",
            "help",
            &["authority", "commit_type"],
            registry
        )
        .unwrap();
        let (first, second) = (Authority::from(0_usize), Authority::from(1_usize));
        let (first_label, second_label) = (first.to_string(), second.to_string());
        counter
            .with_label_values(&[first_label.as_str(), COMMIT_TYPE_FAST_COMMIT])
            .inc_by(3);
        counter
            .with_label_values(&[first_label.as_str(), COMMIT_TYPE_INDIRECT_SKIP])
            .inc_by(2);
        counter
            .with_label_values(&[second_label.as_str(), COMMIT_TYPE_SLOW_COMMIT])
            .inc_by(4);
        let snapshot = collect_snapshot(&registry);
        assert_eq!(snapshot.fast_commits_of(first), 3);
        assert_eq!(snapshot.fast_commits_of(second), 0);
        assert_eq!(snapshot.decided_leaders_of(first), 5);
        assert_eq!(snapshot.decided_leaders_of(second), 4);
        assert_eq!(snapshot.fast_commits(), 3);
        assert_eq!(snapshot.total_committed_leaders(), 7);
    }
}
