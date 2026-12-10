// Copyright (c) Mysten Labs, Inc.
// SPDX-License-Identifier: Apache-2.0

use std::{fmt, num::NonZeroU64, time::Duration};

use serde::{Deserialize, Deserializer, Serialize};

use crate::latency::{ExponentialJitter, LatencyModel};
use crate::loss::LossConfig;
use crate::tcp::TcpConfig;
use crate::uplink::UplinkConfig;
use dag::config::ImportExport;
use replica::config::{LoadGeneratorConfig, ReplicaParameters};

/// Either a single simulation or a suite of simulations to run sequentially.
///
/// The untagged representation lets one YAML file be either a mapping (single
/// config, as before) or a top-level sequence of configs (suite).
#[derive(Serialize, Clone)]
#[serde(untagged)]
pub enum SimulationMode {
    Suite(Vec<SimulationConfig>),
    Single(Box<SimulationConfig>),
}

// Not derived: an untagged derive reports every error inside a config as "data did not match
// any variant", hiding the field at fault.
impl<'de> Deserialize<'de> for SimulationMode {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = serde_yaml::Value::deserialize(deserializer)?;
        let mode = if value.is_sequence() {
            serde_yaml::from_value(value).map(Self::Suite)
        } else {
            serde_yaml::from_value(value).map(|config| Self::Single(Box::new(config)))
        };
        mode.map_err(serde::de::Error::custom)
    }
}

impl SimulationMode {
    pub fn into_configs(self) -> Vec<SimulationConfig> {
        match self {
            SimulationMode::Single(config) => vec![*config],
            SimulationMode::Suite(configs) => configs,
        }
    }
}

impl ImportExport for SimulationMode {}

#[derive(Serialize, Deserialize, Clone)]
pub struct SimulationConfig {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default = "defaults::committee_size")]
    pub committee_size: usize,
    // `singleton_map` keeps enum variants in the `variant: value` map form that configs and
    // exported runs use, rather than serde_yaml's default `!variant` tag.
    #[serde(default, with = "serde_yaml::with::singleton_map")]
    pub latency: LatencyModel,
    /// Extra exponential delay on every message, on top of `latency`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub jitter: Option<ExponentialJitter>,
    #[serde(default, with = "serde_yaml::with::singleton_map")]
    pub topology: NetworkTopology,
    #[serde(default = "defaults::duration_secs")]
    pub duration_secs: u64,
    #[serde(default)]
    pub rng_seed: u64,
    #[serde(default)]
    pub replica_parameters: ReplicaParameters,
    #[serde(default = "defaults::load_generator")]
    pub load_generator: Option<LoadGeneratorConfig>,
    /// Authority indices that send twin blocks in their leader rounds (see docs/simulator.md).
    #[serde(default)]
    pub equivocating_leaders: Vec<usize>,
    /// Snapshot every replica's metrics this often during the run (see docs/simulator.md).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sample_interval_secs: Option<NonZeroU64>,
    /// Record every replica's events (blocks built and admitted, slots decided) into the
    /// result, and into `events.ndjson` when the run writes an output directory.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub record_events: bool,
    /// Every node's uplink: its rate, buffer and packet framing. Messages leave at once when
    /// unset.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub uplink: Option<UplinkConfig>,
    /// Every node's downlink, with the fields of an uplink: messages arrive at once when unset.
    /// A message that finds its buffer full is dropped with `loss` and delayed without.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub downlink: Option<UplinkConfig>,
    /// Packet loss on every link, which then carries datagrams; links are FIFO and lossless
    /// when unset.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub loss: Option<LossConfig>,
    /// Every link a TCP-like byte stream (see [`crate::tcp`]): lost packets are sent again and
    /// hold back what follows them. Unset, links carry messages as `loss` says.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tcp: Option<TcpConfig>,
    /// Nodes that crash during the run, and restart from their WAL if `restart_after_secs`
    /// is set.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub crashes: Vec<Crash>,
}

impl Default for SimulationConfig {
    fn default() -> Self {
        Self {
            name: None,
            committee_size: defaults::committee_size(),
            latency: LatencyModel::default(),
            jitter: None,
            topology: NetworkTopology::default(),
            duration_secs: defaults::duration_secs(),
            rng_seed: 0,
            replica_parameters: ReplicaParameters::default(),
            load_generator: Some(LoadGeneratorConfig::new_for_test()),
            equivocating_leaders: Vec::new(),
            sample_interval_secs: None,
            record_events: false,
            uplink: None,
            downlink: None,
            loss: None,
            tcp: None,
            crashes: Vec::new(),
        }
    }
}

impl SimulationConfig {
    pub fn duration(&self) -> Duration {
        Duration::from_secs(self.duration_secs)
    }

    /// Check the latency, loss, uplink, downlink and crashes of the run.
    pub fn validate(&self) -> Result<(), String> {
        self.latency.validate().map_err(|error| error.to_string())?;
        if let Some(loss) = &self.loss {
            loss.validate_for(self.committee_size)?;
        }
        for link in self.uplink.iter().chain(&self.downlink) {
            link.validate()?;
        }
        self.validate_crashes()
    }

    /// Check that every crash names a node of the committee, happens within the run, restarts
    /// before its end, and that the crashes of one node do not overlap.
    fn validate_crashes(&self) -> Result<(), String> {
        let duration = self.duration().as_secs_f64();
        let mut by_node: Vec<Vec<(f64, f64)>> = vec![Vec::new(); self.committee_size];
        for crash in &self.crashes {
            if crash.node >= self.committee_size {
                return Err(format!(
                    "crash of node {}, outside the committee",
                    crash.node
                ));
            }
            if !(crash.at_secs.is_finite() && 0.0 < crash.at_secs && crash.at_secs < duration) {
                return Err(format!(
                    "crash of node {} at {} s, outside the run",
                    crash.node, crash.at_secs
                ));
            }
            let up = match crash.restart_after_secs {
                Some(after)
                    if after.is_finite() && after > 0.0 && crash.at_secs + after < duration =>
                {
                    crash.at_secs + after
                }
                Some(after) => {
                    return Err(format!(
                        "node {} restarts {after} s after {} s, outside the run",
                        crash.node, crash.at_secs
                    ));
                }
                None => f64::INFINITY,
            };
            by_node[crash.node].push((crash.at_secs, up));
        }
        for (node, mut spans) in by_node.into_iter().enumerate() {
            spans.sort_by(|a, b| a.0.total_cmp(&b.0));
            if spans.windows(2).any(|pair| pair[1].0 <= pair[0].1) {
                return Err(format!("crashes of node {node} overlap"));
            }
        }
        Ok(())
    }
}

impl ImportExport for SimulationConfig {}

/// A node that stops at `at_secs`, dropping its connections, and restarts from its WAL
/// `restart_after_secs` later, reconnecting to the peers the topology links it to; without a
/// restart it stays down to the end of the run.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
pub struct Crash {
    pub node: usize,
    pub at_secs: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub restart_after_secs: Option<f64>,
}

#[derive(Serialize, Deserialize, Debug, Clone, Default)]
#[serde(rename_all = "camelCase")]
pub enum NetworkTopology {
    #[default]
    FullMesh,
    OneDown(usize),
    Partition(Vec<Vec<usize>>),
    Star(usize),
}

impl NetworkTopology {
    /// Whether the topology connects nodes `a` and `b`.
    pub fn links(&self, a: usize, b: usize) -> bool {
        match self {
            Self::FullMesh => true,
            Self::OneDown(excluded) => a != *excluded && b != *excluded,
            Self::Partition(groups) => groups
                .iter()
                .any(|group| group.contains(&a) && group.contains(&b)),
            Self::Star(center) => a == *center || b == *center,
        }
    }
}

impl fmt::Display for NetworkTopology {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::FullMesh => f.write_str("full mesh"),
            Self::OneDown(index) => write!(f, "one down ({index})"),
            Self::Star(center) => write!(f, "star (center={center})"),
            Self::Partition(groups) => {
                f.write_str("partition (")?;
                for (i, group) in groups.iter().enumerate() {
                    if i > 0 {
                        f.write_str(",")?;
                    }
                    f.write_str("[")?;
                    for (j, index) in group.iter().enumerate() {
                        if j > 0 {
                            f.write_str(",")?;
                        }
                        write!(f, "{index}")?;
                    }
                    f.write_str("]")?;
                }
                f.write_str(")")
            }
        }
    }
}

mod defaults {
    use replica::config::LoadGeneratorConfig;

    pub fn committee_size() -> usize {
        10
    }
    pub fn duration_secs() -> u64 {
        20
    }
    pub fn load_generator() -> Option<LoadGeneratorConfig> {
        Some(LoadGeneratorConfig::new_for_test())
    }
}
