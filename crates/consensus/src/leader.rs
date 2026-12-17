// Copyright (c) Mysten Labs, Inc.
// SPDX-License-Identifier: Apache-2.0

use dag::{authority::Authority, block::RoundNumber};

/// Shifts the fake coin's schedule off the sync round-robin.
const FAKE_COIN_SEED: RoundNumber = 5;

/// Determines the leader for each round. Different
/// consensus protocols may use different election
/// strategies; this struct encapsulates that choice.
#[derive(Clone, Copy)]
pub struct LeaderElector {
    committee_len: usize,
    /// Experiment knob: every round-robin slot elects this authority; the coin is unaffected.
    fixed_leader: Option<Authority>,
}

impl LeaderElector {
    pub fn new(committee_len: usize) -> Self {
        Self {
            committee_len,
            fixed_leader: None,
        }
    }

    /// The same elector with every round-robin slot led by `leader`.
    pub fn with_fixed_leader(self, leader: Authority) -> Self {
        Self {
            fixed_leader: Some(leader),
            ..self
        }
    }

    /// Round-robin leader election.
    pub fn elect_leader(&self, round: RoundNumber) -> Authority {
        self.fixed_leader.unwrap_or_else(|| self.round_robin(round))
    }

    /// Stand-in for the common coin: shifted round-robin. Fully predictable —
    /// real unpredictability requires the threshold coin, which we assume;
    /// adversary models must not consult it.
    pub fn elect_fake_coin_leader(&self, round: RoundNumber) -> Authority {
        self.round_robin(round + FAKE_COIN_SEED)
    }

    fn round_robin(&self, round: RoundNumber) -> Authority {
        Authority::new(round % self.committee_len as u64)
    }
}

#[cfg(test)]
mod tests {
    use dag::authority::Authority;

    use super::LeaderElector;

    #[test]
    fn fixed_leader_pins_round_robin_but_not_the_coin() {
        let elector = LeaderElector::new(4);
        let fixed = elector.with_fixed_leader(Authority::new(2));
        for round in 0..12 {
            assert_eq!(fixed.elect_leader(round), Authority::new(2));
            assert_eq!(
                fixed.elect_fake_coin_leader(round),
                elector.elect_fake_coin_leader(round)
            );
        }
        assert_eq!(elector.elect_leader(5), Authority::new(1));
    }
}
