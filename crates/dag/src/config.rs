// Copyright (c) Mysten Labs, Inc.
// SPDX-License-Identifier: Apache-2.0

use std::{
    fs, io,
    net::SocketAddr,
    path::{Path, PathBuf},
    time::Duration,
};

use serde::{Deserialize, Serialize, de::DeserializeOwned};

use crate::{committee::Stake, crypto::PublicKey};

#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error("{path}: {source}")]
    Io { path: PathBuf, source: io::Error },
    #[error("{path}: {source}")]
    Format {
        path: PathBuf,
        source: serde_yaml::Error,
    },
}

pub trait ImportExport: Serialize + DeserializeOwned {
    fn load<P: AsRef<Path>>(path: P) -> Result<Self, ConfigError> {
        let path = path.as_ref();
        let content = fs::read_to_string(path).map_err(|source| ConfigError::Io {
            path: path.to_path_buf(),
            source,
        })?;
        serde_yaml::from_str(&content).map_err(|source| ConfigError::Format {
            path: path.to_path_buf(),
            source,
        })
    }

    fn to_yaml(&self) -> String {
        serde_yaml::to_string(self).expect("Failed to serialize config to YAML")
    }

    fn print<P: AsRef<Path>>(&self, path: P) -> Result<(), ConfigError> {
        let path = path.as_ref();
        let content = serde_yaml::to_string(self).map_err(|source| ConfigError::Format {
            path: path.to_path_buf(),
            source,
        })?;
        fs::write(path, content).map_err(|source| ConfigError::Io {
            path: path.to_path_buf(),
            source,
        })
    }
}

#[derive(Serialize, Deserialize, Clone)]
pub struct DagParameters {
    /// Override the round timeout. When `None`, the runtime falls
    /// back to the chosen consensus protocol's default.
    #[serde(default)]
    pub round_timeout: Option<Duration>,
    #[serde(default = "dag_defaults::default_max_block_size")]
    pub max_block_size: usize,
    #[serde(default = "dag_defaults::default_enable_synchronizer")]
    pub enable_synchronizer: bool,
    #[serde(default = "dag_defaults::default_fsync")]
    pub fsync: bool,
    /// How blocks travel between replicas.
    #[serde(default)]
    pub sync: SyncParameters,
    /// When a replica builds its next block before the round timeout.
    #[serde(default, skip_serializing_if = "BuildRule::is_stock")]
    pub build: BuildRule,
    /// The shape of the DAG: stock mysticeti, or the K-partial designs. In the `variant: value`
    /// map form of the other enums of configs.
    #[serde(
        default,
        skip_serializing_if = "Design::is_stock",
        with = "serde_yaml::with::singleton_map"
    )]
    pub design: Design,
    /// The least time, in ms, between a replica's blocks at the frontier: a block of a round no
    /// other author has a block of yet waits this long after the replica's previous block. A
    /// replica behind the others builds at once. No pacing when unset.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pace_ms: Option<u64>,
    /// Carry blocks, fragments and coded symbols over UDP, one packet each, instead of TCP; the
    /// other messages stay on TCP. Real networking only: the simulator has its own links.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub udp: Option<UdpParameters>,
}

/// The UDP transport of a replica.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
#[serde(default)]
pub struct UdpParameters {
    /// The rate at which a replica sends its packets, over all peers, in Mb/s.
    pub rate_mbps: f64,
    /// The size of the socket's send and receive buffers, in bytes.
    pub buffer_bytes: usize,
    /// The share of received packets dropped on purpose, to test under loss.
    pub drop: f64,
}

impl Default for UdpParameters {
    fn default() -> Self {
        Self {
            rate_mbps: 1000.0,
            buffer_bytes: 8 << 20,
            drop: 0.0,
        }
    }
}

/// The shape of the DAG and what a replica needs before it admits a block.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, Default, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
pub enum Design {
    /// Stock mysticeti: a block references a quorum of the round below and any earlier blocks
    /// not yet referenced; a replica admits a block once it holds its whole causal history.
    #[default]
    Stock,
    /// The K-partial designs (`SValid`), dense or, when `sparse`, also sparse: a replica admits a
    /// block once it holds the windows to `depth` of its references. A committed leader outputs
    /// its available sub-DAG to `output` rounds below it (`depth` when unset).
    Kpartial {
        depth: u64,
        sparse: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        output: Option<u64>,
    },
}

impl Design {
    pub fn is_stock(&self) -> bool {
        *self == Self::Stock
    }
}

/// When a replica holding a quorum of round r builds its block of round r + 1 before the round
/// timeout.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, Default, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
pub enum BuildRule {
    /// Once it holds the leader blocks of round r from every connected leader.
    #[default]
    Stock,
    /// At once when f + 1 other authors hold blocks of round r + 1. Otherwise once it holds the
    /// leader blocks of round r of the connected leaders that have not passed r without one, and
    /// votes from a quorum of round r for each undecided leader block of round r − 1 it holds.
    Reactive,
}

impl BuildRule {
    pub fn is_stock(&self) -> bool {
        *self == Self::Stock
    }
}

/// How blocks travel between replicas.
#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq)]
#[serde(default)]
pub struct SyncParameters {
    /// Stream a subscriber all of the replica's own blocks it lacks, batch after batch, rather
    /// than one batch for each block the replica builds; a peer that catches up then receives
    /// history as fast as the links carry it, not about one batch a round.
    pub stream_backlog: bool,
    /// Pull missing blocks from the authors of the blocks waiting for them (see
    /// [`PullParameters`]); without it, the stock fetcher asks a random peer for blocks missing
    /// for 15 s.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pull: Option<PullParameters>,
    /// Resend a subscription to a peer from which nothing has arrived for this many ms: on lossy
    /// links the first may be lost.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub resubscribe_ms: Option<u64>,
    /// Send coded symbols over the fragments of recent rounds (see [`Coding`]); none when unset.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub coding: Option<Coding>,
}

/// Coded symbols (see [`crate::sync::coding`]): at each [`CodingTrigger`] a replica sends, over
/// the blocks it holds whole of the trigger's rounds, the 99.9th percentile of the fragments lost
/// at `loss` plus `margin` symbols, spread over its peers in turn.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
#[serde(default)]
pub struct Coding {
    /// The loss per packet the replica assumes.
    pub loss: f64,
    /// When a batch is sent and over which rounds.
    pub trigger: CodingTrigger,
    pub span: u64,
    pub margin: u64,
    /// A batch also covers the blocks of older rounds first held since the last batch, less this
    /// long.
    pub recent_ms: u64,
    /// A replica that has sent no batch for this long sends one over the rounds above its quorum
    /// round.
    pub idle_ms: u64,
    /// Symbols are kept for this many rounds below the highest received.
    pub keep_rounds: u64,
    /// A block held in part is pulled only this long after it is first found incomplete, so that
    /// symbols may repair it first (its repair deadline).
    pub repair_ms: u64,
    /// Payloads computed only when a fragment is decoded (simulator; see
    /// [`crate::sync::coding::Payload::Virtual`]).
    pub virtual_payload: bool,
    /// Size the symbols for each receiver from its reported loss and margin (see
    /// [`AdaptiveCoding`]); without it, every batch assumes `loss` and `margin`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub adaptive: Option<AdaptiveCoding>,
}

/// Adaptive coding (see [`crate::sync::loss`]): each receiver reports its estimated loss p and
/// margin m, and a sender gives it its share of `(q999(p · F) + m) / (1 − p)` symbols for a batch
/// over F fragments.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
#[serde(default)]
pub struct AdaptiveCoding {
    /// Time constant of the fast estimate.
    pub fast_ms: u64,
    /// Time constant of the slow estimate.
    pub slow_ms: u64,
    /// The fast estimate is used when it exceeds the slow one by this many standard errors.
    pub gate: f64,
    /// The slow estimate restarts when the fast one departs from it by this many standard
    /// errors, at most once per three fast time constants.
    pub reset: f64,
    /// The Beta prior of the estimate: fragments lost and received.
    pub prior_lost: f64,
    pub prior_received: f64,
    /// The highest loss a budget plans for: more symbols do not repair an outage.
    pub loss_cap: f64,
    /// The margin is multiplied by `margin_up` after a quorum round with a miss, and lowered by
    /// `margin_down` after one without, within `margin_min..=margin_max`.
    pub margin_up: f64,
    pub margin_down: f64,
    pub margin_min: f64,
    pub margin_max: f64,
    /// A peer counts as live, sending symbols, while a push from it arrived within this long:
    /// a receiver's need is divided among the live senders.
    pub live_ms: u64,
}

impl Default for AdaptiveCoding {
    fn default() -> Self {
        Self {
            fast_ms: 100,
            slow_ms: 2_000,
            gate: 2.0,
            reset: 3.0,
            prior_lost: 0.2,
            prior_received: 19.8,
            loss_cap: 0.25,
            margin_up: 2.0,
            margin_down: 0.05,
            margin_min: 6.0,
            margin_max: 30.0,
            live_ms: 1_000,
        }
    }
}

/// When a replica sends a batch of symbols, and over which rounds.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq, Default)]
#[serde(rename_all = "kebab-case")]
pub enum CodingTrigger {
    /// On first holding whole blocks of round r from `f + 1` other authors: over round r and the
    /// `span - 1` below.
    Held,
    /// The same moment, over the `span` rounds below r.
    HeldBelow,
    /// On building its block of round r: over the `span` rounds below r, which its block
    /// depends on.
    Build,
    /// Both: on building round r over the `span` rounds below it, and on first holding whole
    /// blocks of round r from `f + 1` other authors over round r alone.
    #[default]
    Hybrid,
}

impl Default for Coding {
    fn default() -> Self {
        Self {
            loss: 0.01,
            trigger: CodingTrigger::Hybrid,
            span: 2,
            margin: 3,
            recent_ms: 100,
            idle_ms: 150,
            keep_rounds: 8,
            repair_ms: 200,
            virtual_payload: false,
            adaptive: None,
        }
    }
}

/// When and whom a replica asks for the blocks it lacks.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
#[serde(default)]
pub struct PullParameters {
    /// A missing block is requested this long after it is first found missing, and at once when
    /// the replica is behind.
    pub timer_ms: u64,
    /// The interval between two requests for one block before any backoff; `timer_ms` when
    /// unset.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retry_ms: Option<u64>,
    /// After this many requests for one block, the interval between them doubles each time.
    pub backoff_after: u32,
    /// The longest interval between two requests for one block.
    pub retry_cap_ms: u64,
    /// Stop pulling a block more than this many rounds below the lowest undecided leader; never
    /// when unset. Only K-partial admission may stop.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub depth: Option<u64>,
    /// How often the puller looks for missing blocks.
    pub tick_ms: u64,
    /// Retry timeouts from the measured response times and a window of references in flight (see
    /// [`AdaptivePull`]); without it, retries follow `timer_ms`, `backoff_after` and `retry_cap_ms`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub adaptive: Option<AdaptivePull>,
    /// Blocks carry the bitmap of their window (see [`crate::window`]), to the depth K of the
    /// K-partial design or [`STOCK_BITMAP_DEPTH`] under the stock design.
    pub bitmap: bool,
}

/// The depth of the window bitmap under the stock design, whose admission has no K.
pub const STOCK_BITMAP_DEPTH: u64 = 6;

/// The congestion control of the pull: a retry timeout from the smoothed response time, and a
/// window of references in flight that shrinks by `decrease` when the queueing delay exceeds
/// `queue_target_ms` and grows otherwise.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
#[serde(default)]
pub struct AdaptivePull {
    /// Mean deviations of the response time in the timeout.
    pub deviations: u32,
    pub initial_rto_ms: u64,
    pub min_rto_ms: u64,
    pub max_rto_ms: u64,
    pub initial_window: usize,
    pub min_window: usize,
    pub max_window: usize,
    /// The queueing delay above which the window shrinks.
    pub queue_target_ms: u64,
    /// The factor by which it shrinks.
    pub decrease: f64,
    /// How long the least one-way delay from each peer is remembered as its base.
    pub base_window_ms: u64,
}

impl Default for AdaptivePull {
    fn default() -> Self {
        Self {
            deviations: 1,
            initial_rto_ms: 500,
            min_rto_ms: 50,
            max_rto_ms: 10_000,
            initial_window: 20,
            min_window: 10,
            max_window: 2_000,
            queue_target_ms: 100,
            decrease: 0.7,
            base_window_ms: 60_000,
        }
    }
}

impl Default for PullParameters {
    fn default() -> Self {
        Self {
            timer_ms: 500,
            retry_ms: None,
            backoff_after: 3,
            retry_cap_ms: 2000,
            depth: None,
            tick_ms: 10,
            adaptive: None,
            bitmap: false,
        }
    }
}

impl PullParameters {
    /// The depth of the window bitmap blocks carry under `design`, if they carry one.
    pub fn bitmap_depth(&self, design: Design) -> Option<u64> {
        self.bitmap.then_some(match design {
            Design::Kpartial { depth, .. } => depth,
            Design::Stock => STOCK_BITMAP_DEPTH,
        })
    }

    /// The wait after the `tries`-th request for a block before the next.
    pub fn retry_after(&self, tries: u32) -> Duration {
        let base = self.retry_ms.unwrap_or(self.timer_ms);
        let doublings = tries
            .saturating_sub(self.backoff_after.saturating_sub(1))
            .min(30);
        let ms =
            (base as f64 * f64::from(1u32 << doublings)).min(self.retry_cap_ms.max(base) as f64);
        Duration::from_millis(ms as u64)
    }
}

pub mod dag_defaults {
    pub fn default_max_block_size() -> usize {
        4 * 1024 * 1024
    }

    pub fn default_enable_synchronizer() -> bool {
        true
    }

    pub fn default_fsync() -> bool {
        false
    }
}

impl Default for DagParameters {
    fn default() -> Self {
        Self {
            round_timeout: None,
            max_block_size: dag_defaults::default_max_block_size(),
            enable_synchronizer: dag_defaults::default_enable_synchronizer(),
            fsync: dag_defaults::default_fsync(),
            sync: SyncParameters::default(),
            build: BuildRule::Stock,
            design: Design::Stock,
            pace_ms: None,
            udp: None,
        }
    }
}

#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct ReplicaIdentifier {
    pub public_key: PublicKey,
    pub stake: Stake,
    pub network_address: SocketAddr,
    pub metrics_address: SocketAddr,
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::PullParameters;

    #[test]
    fn retries_back_off_after_the_configured_tries_up_to_the_cap() {
        let pull = PullParameters {
            timer_ms: 100,
            backoff_after: 3,
            retry_cap_ms: 1000,
            ..Default::default()
        };
        let waits: Vec<_> = (1..=7).map(|tries| pull.retry_after(tries)).collect();
        let ms = |x| Duration::from_millis(x);
        assert_eq!(
            waits,
            [
                ms(100),
                ms(100),
                ms(200),
                ms(400),
                ms(800),
                ms(1000),
                ms(1000)
            ]
        );
    }
}
