// Copyright (c) Mysten Labs, Inc.
// SPDX-License-Identifier: Apache-2.0

use std::{fmt, num::NonZeroU64, time::Duration};

use serde::{Deserialize, Deserializer, Serialize};

use crate::latency::{ExponentialJitter, LatencyModel};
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
        }
    }
}

impl SimulationConfig {
    pub fn duration(&self) -> Duration {
        Duration::from_secs(self.duration_secs)
    }
}

impl ImportExport for SimulationConfig {}

#[derive(Serialize, Deserialize, Debug, Clone, Default)]
#[serde(rename_all = "camelCase")]
pub enum NetworkTopology {
    #[default]
    FullMesh,
    OneDown(usize),
    Partition(Vec<Vec<usize>>),
    Star(usize),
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
