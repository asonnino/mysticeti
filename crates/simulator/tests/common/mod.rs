// Copyright (c) Mysten Labs, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Helpers shared by the simulator tests.

use std::num::NonZeroUsize;

use consensus::protocol::ConsensusProtocol;
use dag::config::Design;
use replica::result::RunResult;
use simulator::SimulationConfig;

/// The number of leaders each node committed.
pub fn commits(result: &RunResult<SimulationConfig>) -> Vec<usize> {
    result
        .storages
        .iter()
        .map(|storage| storage.iter_commits().count())
        .collect()
}

/// The two commit rules of the K-partial design, with one leader a round.
pub fn both_rules() -> [ConsensusProtocol; 2] {
    [
        ConsensusProtocol::Mysticeti {
            leader_count: NonZeroUsize::MIN,
        },
        ConsensusProtocol::BlueBottlePartiallySynchronous {
            leader_count: NonZeroUsize::MIN,
        },
    ]
}

/// The sparse K-partial design with windows deep enough never to cut history.
pub const SPARSE: Design = Design::Kpartial {
    depth: 1000,
    sparse: true,
    output: None,
};
