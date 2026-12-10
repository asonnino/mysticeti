// Copyright (c) Mysten Labs, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Packet loss, and the delay schedules of a choppy network. With a loss config, links carry
//! datagrams: each packet of a message is dropped with the probability its route has at the
//! time, a message arrives only if all its packets do, and messages arrive in the order of their
//! own delivery times rather than in the order sent.
//!
//! A packet from `a` to `b` survives every source of loss independently: the loss of every link,
//! `a`'s loss as a sender and `b`'s as a receiver ([`NodeLoss`]), and the bursts of `a`'s and
//! `b`'s access links ([`Bursts`]).

use std::{sync::Mutex, time::Duration};

use rand::Rng;
use serde::{Deserialize, Serialize};

/// A draw from the exponential distribution of mean `mean`.
fn exponential(mean: f64, rng: &mut impl Rng) -> f64 {
    -mean * (1.0 - rng.gen_range(0.0..1.0f64)).ln()
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct LossConfig {
    /// Probability that each packet is dropped, on every link.
    pub packet_loss: f64,
    /// From each step's time on, every link drops packets with its probability instead.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub steps: Vec<LossStep>,
    /// Further loss of the packets some nodes send or receive, each over a window of time.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub nodes: Vec<NodeLoss>,
    /// Bursts of loss on every node's access link.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bursts: Option<Bursts>,
    /// From each step's time on, every message sent takes a further delay on its way, drawn
    /// from an exponential of the step's mean; a mean of zero ends the delay.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub delay_steps: Vec<DelayStep>,
}

/// Loss of the packets `node` sends and receives, from `from_secs` until `until_secs`.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct NodeLoss {
    pub node: usize,
    #[serde(default)]
    pub sender: f64,
    #[serde(default)]
    pub receiver: f64,
    #[serde(default)]
    pub from_secs: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub until_secs: Option<f64>,
}

/// Gilbert–Elliott bursts: each channel alternates between a good state and a bad one, in which
/// it drops each packet it carries with probability `bad_loss`; the times in each state are
/// exponential with the given means.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct Bursts {
    pub good_secs: f64,
    pub bad_secs: f64,
    pub bad_loss: f64,
    #[serde(default)]
    pub scope: BurstScope,
}

/// The channels that burst.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, Default, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
pub enum BurstScope {
    /// Each node's access link, which carries every packet to or from the node: all its links
    /// lose packets together.
    #[default]
    Node,
    /// Each direction of each link, apart from the others.
    Link,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct DelayStep {
    pub at_secs: f64,
    pub mean_ms: f64,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct LossStep {
    pub at_secs: f64,
    pub packet_loss: f64,
    /// Reach `packet_loss` at `at_secs` along a line from the loss at the previous step (or at
    /// the start), rather than at once.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub ramp: bool,
}

impl LossConfig {
    pub fn new(packet_loss: f64) -> Self {
        Self {
            packet_loss,
            steps: Vec::new(),
            nodes: Vec::new(),
            bursts: None,
            delay_steps: Vec::new(),
        }
    }

    pub fn validate(&self) -> Result<(), String> {
        let probability = |p: f64| (0.0..=1.0).contains(&p);
        let probabilities = std::iter::once(self.packet_loss)
            .chain(self.steps.iter().map(|s| s.packet_loss))
            .chain(self.nodes.iter().flat_map(|n| [n.sender, n.receiver]))
            .chain(self.bursts.iter().map(|b| b.bad_loss));
        if !probabilities.into_iter().all(probability) {
            return Err("packet loss must lie in [0, 1]".to_string());
        }
        if !self
            .steps
            .windows(2)
            .all(|pair| pair[0].at_secs < pair[1].at_secs)
            || !self
                .delay_steps
                .windows(2)
                .all(|pair| pair[0].at_secs < pair[1].at_secs)
        {
            return Err("loss and delay steps must be in increasing time".to_string());
        }
        if self
            .delay_steps
            .iter()
            .any(|step| !(step.mean_ms.is_finite() && step.mean_ms >= 0.0))
        {
            return Err("delay means must be finite and not negative".to_string());
        }
        if self
            .bursts
            .as_ref()
            .is_some_and(|b| !(b.good_secs > 0.0 && b.bad_secs > 0.0))
        {
            return Err("burst state times must be positive".to_string());
        }
        Ok(())
    }

    /// The validation of [`Self::validate`], and every node named is one of `committee_size`.
    pub fn validate_for(&self, committee_size: usize) -> Result<(), String> {
        self.validate()?;
        match self.nodes.iter().find(|n| n.node >= committee_size) {
            Some(n) => Err(format!("loss of node {} outside the committee", n.node)),
            None => Ok(()),
        }
    }

    /// The probability a packet is dropped at `time` into the run.
    pub fn at(&self, time: Duration) -> f64 {
        let seconds = time.as_secs_f64();
        let next = self.steps.partition_point(|step| step.at_secs <= seconds);
        let (from_secs, from_loss) = match next.checked_sub(1) {
            Some(last) => (self.steps[last].at_secs, self.steps[last].packet_loss),
            None => (0.0, self.packet_loss),
        };
        match self.steps.get(next) {
            Some(step) if step.ramp && step.at_secs > from_secs => {
                let share = ((seconds - from_secs) / (step.at_secs - from_secs)).clamp(0.0, 1.0);
                from_loss + share * (step.packet_loss - from_loss)
            }
            _ => from_loss,
        }
    }

    /// The probability `node` drops a packet it sends (`sender`) or receives at `time`.
    fn node_at(&self, node: usize, sender: bool, time: Duration) -> f64 {
        let seconds = time.as_secs_f64();
        let survives: f64 = self
            .nodes
            .iter()
            .filter(|n| {
                n.node == node
                    && n.from_secs <= seconds
                    && n.until_secs.is_none_or(|until| seconds < until)
            })
            .map(|n| 1.0 - if sender { n.sender } else { n.receiver })
            .product();
        1.0 - survives
    }

    /// The mean of the delay added at `time`, in ms.
    fn delay_at(&self, time: Duration) -> f64 {
        let seconds = time.as_secs_f64();
        self.delay_steps
            .iter()
            .rev()
            .find(|step| step.at_secs <= seconds)
            .map_or(0.0, |step| step.mean_ms)
    }
}

/// The loss of one run: its config, and the state of every bursting channel.
pub struct Loss {
    config: LossConfig,
    nodes: usize,
    /// For each channel, whether it is in the bad state, and until when.
    channels: Mutex<Vec<(bool, Duration)>>,
}

impl Loss {
    pub fn new(config: LossConfig, committee_size: usize) -> Self {
        let channels = match config.bursts.as_ref().map(|b| b.scope) {
            Some(BurstScope::Node) => committee_size,
            Some(BurstScope::Link) => committee_size * committee_size,
            None => 0,
        };
        Self {
            config,
            nodes: committee_size,
            channels: Mutex::new(vec![(false, Duration::ZERO); channels]),
        }
    }

    /// Whether `channel` is in the bad state at `time`; the state is advanced lazily, so
    /// queries must come in increasing time (as the simulator's do).
    fn bad(&self, channel: usize, time: Duration, rng: &mut impl Rng) -> bool {
        let Some(bursts) = &self.config.bursts else {
            return false;
        };
        let mut channels = self.channels.lock().expect("loss poisoned");
        let (bad, until) = &mut channels[channel];
        while *until <= time {
            if *until > Duration::ZERO {
                *bad = !*bad;
            }
            let mean = if *bad {
                bursts.bad_secs
            } else {
                bursts.good_secs
            };
            *until += Duration::from_secs_f64(exponential(mean, rng));
        }
        *bad
    }

    /// The probability a packet from `from` to `to` sent at `time` is dropped.
    pub fn at(&self, from: usize, to: usize, time: Duration, rng: &mut impl Rng) -> f64 {
        let config = &self.config;
        let mut survives = (1.0 - config.at(time))
            * (1.0 - config.node_at(from, true, time))
            * (1.0 - config.node_at(to, false, time));
        if let Some(bursts) = &config.bursts {
            let channels = match bursts.scope {
                BurstScope::Node => vec![from, to],
                BurstScope::Link => vec![from * self.nodes + to],
            };
            for channel in channels {
                if self.bad(channel, time, rng) {
                    survives *= 1.0 - bursts.bad_loss;
                }
            }
        }
        1.0 - survives
    }

    /// Whether a message of `packets` packets from `from` to `to`, sent at `time`, is lost:
    /// whether any of its packets is dropped.
    pub fn drops(
        &self,
        from: usize,
        to: usize,
        time: Duration,
        packets: u64,
        rng: &mut impl Rng,
    ) -> bool {
        let p = self.at(from, to, time, rng);
        p > 0.0 && (0..packets).any(|_| rng.gen_bool(p.min(1.0)))
    }

    /// Which of the `packets` packets of a message from `from` to `to`, sent at `time`, are
    /// dropped, each independently.
    pub fn lost(
        &self,
        from: usize,
        to: usize,
        time: Duration,
        packets: u64,
        rng: &mut impl Rng,
    ) -> Vec<bool> {
        let p = self.at(from, to, time, rng);
        if p <= 0.0 {
            return vec![false; packets as usize];
        }
        (0..packets).map(|_| rng.gen_bool(p.min(1.0))).collect()
    }

    /// The further delay of a message sent at `time`.
    pub fn delay(&self, time: Duration, rng: &mut impl Rng) -> Duration {
        let mean = self.config.delay_at(time);
        if mean <= 0.0 {
            return Duration::ZERO;
        }
        Duration::from_secs_f64(exponential(mean, rng) / 1e3)
    }
}

/// The loss of one direction of one link: the run's loss, and the link's ends.
#[derive(Clone)]
pub struct LinkLoss {
    pub loss: std::sync::Arc<Loss>,
    pub from: usize,
    pub to: usize,
}

impl LinkLoss {
    pub fn drops(&self, time: Duration, packets: u64, rng: &mut impl Rng) -> bool {
        self.loss.drops(self.from, self.to, time, packets, rng)
    }

    pub fn lost(&self, time: Duration, packets: u64, rng: &mut impl Rng) -> Vec<bool> {
        self.loss.lost(self.from, self.to, time, packets, rng)
    }

    pub fn delay(&self, time: Duration, rng: &mut impl Rng) -> Duration {
        self.loss.delay(time, rng)
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use rand::{SeedableRng, rngs::StdRng};

    use super::{BurstScope, Bursts, DelayStep, Loss, LossConfig, LossStep, NodeLoss};

    fn rate(loss: &Loss, from: usize, to: usize, seconds: f64, trials: u32) -> f64 {
        let mut rng = StdRng::seed_from_u64(7);
        let time = Duration::from_secs_f64(seconds);
        (0..trials)
            .filter(|_| loss.drops(from, to, time, 1, &mut rng))
            .count() as f64
            / trials as f64
    }

    #[test]
    fn steps_set_the_loss_from_their_time() {
        let config = LossConfig {
            packet_loss: 0.01,
            ..LossConfig::new(0.0)
        };
        let config = LossConfig {
            steps: vec![
                LossStep {
                    at_secs: 2.0,
                    packet_loss: 0.05,
                    ramp: false,
                },
                LossStep {
                    at_secs: 4.0,
                    packet_loss: 0.0,
                    ramp: false,
                },
            ],
            ..config
        };
        assert!(config.validate().is_ok());
        assert_eq!(config.at(Duration::from_secs(1)), 0.01);
        assert_eq!(config.at(Duration::from_secs(2)), 0.05);
        assert_eq!(config.at(Duration::from_secs(3)), 0.05);
        assert_eq!(config.at(Duration::from_secs(9)), 0.0);
    }

    #[test]
    fn a_ramp_moves_the_loss_along_a_line() {
        let config = LossConfig {
            steps: vec![
                LossStep {
                    at_secs: 2.0,
                    packet_loss: 0.1,
                    ramp: true,
                },
                LossStep {
                    at_secs: 4.0,
                    packet_loss: 0.0,
                    ramp: true,
                },
            ],
            ..LossConfig::new(0.0)
        };
        let at = |seconds| config.at(Duration::from_secs_f64(seconds));
        assert_eq!(at(0.0), 0.0);
        assert!((at(1.0) - 0.05).abs() < 1e-12);
        assert!((at(2.0) - 0.1).abs() < 1e-12);
        assert!((at(3.5) - 0.025).abs() < 1e-12);
        assert_eq!(at(5.0), 0.0);
    }

    #[test]
    fn link_bursts_leave_the_other_links_of_a_node_alone() {
        let bursts = |scope| LossConfig {
            bursts: Some(Bursts {
                good_secs: 0.5,
                bad_secs: 0.5,
                bad_loss: 1.0,
                scope,
            }),
            ..LossConfig::new(0.0)
        };
        // Whether the links 0 -> 1 and 0 -> 2 are bad together, sampled every ms for 100 s.
        let together = |scope| {
            let loss = Loss::new(bursts(scope), 3);
            let mut rng = StdRng::seed_from_u64(9);
            (0..100_000)
                .filter(|&i| {
                    let time = Duration::from_millis(i);
                    let a = loss.at(0, 1, time, &mut rng) > 0.0;
                    let b = loss.at(0, 2, time, &mut rng) > 0.0;
                    a == b
                })
                .count() as f64
                / 100_000.0
        };
        // Through one access link (node 0's, and the receivers'), the two links are bad
        // together more often than two links apart, which agree half the time.
        assert!((together(BurstScope::Link) - 0.5).abs() < 0.1);
        assert!(together(BurstScope::Node) > 0.6);
    }

    #[test]
    fn a_message_is_lost_when_any_packet_is() {
        let loss = Loss::new(LossConfig::new(0.1), 2);
        let mut rng = StdRng::seed_from_u64(0);
        let trials = 20_000;
        let mut rate = |packets| {
            (0..trials)
                .filter(|_| loss.drops(0, 1, Duration::ZERO, packets, &mut rng))
                .count() as f64
                / trials as f64
        };
        // 1 − 0.9 = 0.1 for one packet; 1 − 0.9⁸ ≈ 0.57 for eight.
        assert!((rate(1) - 0.1).abs() < 0.01);
        assert!((rate(8) - 0.5695).abs() < 0.02);
        let mut rng = StdRng::seed_from_u64(1);
        let lossless = Loss::new(LossConfig::new(0.0), 2);
        assert!(!lossless.drops(0, 1, Duration::ZERO, 100, &mut rng));
    }

    #[test]
    fn a_node_drops_what_it_sends_or_receives_within_its_window() {
        let config = LossConfig {
            nodes: vec![NodeLoss {
                node: 1,
                sender: 0.5,
                receiver: 0.2,
                from_secs: 2.0,
                until_secs: Some(4.0),
            }],
            ..LossConfig::new(0.0)
        };
        assert!(config.validate_for(2).is_ok());
        assert!(config.validate_for(1).is_err());
        let loss = Loss::new(config, 3);
        assert_eq!(rate(&loss, 1, 0, 1.0, 1000), 0.0);
        assert!((rate(&loss, 1, 0, 3.0, 20_000) - 0.5).abs() < 0.02);
        assert!((rate(&loss, 0, 1, 3.0, 20_000) - 0.2).abs() < 0.02);
        assert_eq!(rate(&loss, 0, 2, 3.0, 1000), 0.0);
        assert_eq!(rate(&loss, 1, 0, 4.0, 1000), 0.0);
    }

    #[test]
    fn bursts_hold_a_node_in_the_bad_state_for_its_mean_share_of_the_time() {
        // Good for 0.9 s and bad for 0.1 s on average: a tenth of the time, every packet to or
        // from the node is lost, and losses come in runs.
        let config = LossConfig {
            bursts: Some(Bursts {
                good_secs: 0.9,
                bad_secs: 0.1,
                bad_loss: 1.0,
                scope: BurstScope::Node,
            }),
            ..LossConfig::new(0.0)
        };
        assert!(config.validate().is_ok());
        let loss = Loss::new(config, 2);
        let mut rng = StdRng::seed_from_u64(3);
        let samples: Vec<bool> = (0..200_000)
            .map(|i| loss.bad(0, Duration::from_millis(i), &mut rng))
            .collect();
        let share = samples.iter().filter(|&&b| b).count() as f64 / samples.len() as f64;
        assert!((share - 0.1).abs() < 0.02, "bad {share} of the time");
        let bursts = samples.windows(2).filter(|w| !w[0] && w[1]).count();
        // About 200 bursts of 100 samples each, not 20 000 isolated losses.
        assert!((120..300).contains(&bursts), "{bursts} bursts");
    }

    #[test]
    fn delay_steps_add_an_exponential_delay_from_their_time() {
        let config = LossConfig {
            delay_steps: vec![
                DelayStep {
                    at_secs: 1.0,
                    mean_ms: 50.0,
                },
                DelayStep {
                    at_secs: 2.0,
                    mean_ms: 0.0,
                },
            ],
            ..LossConfig::new(0.0)
        };
        assert!(config.validate().is_ok());
        let loss = Loss::new(config, 2);
        let mut rng = StdRng::seed_from_u64(5);
        let mean = |seconds: f64, rng: &mut StdRng| {
            (0..20_000)
                .map(|_| {
                    loss.delay(Duration::from_secs_f64(seconds), rng)
                        .as_secs_f64()
                })
                .sum::<f64>()
                / 20_000.0
                * 1e3
        };
        assert_eq!(mean(0.5, &mut rng), 0.0);
        assert!((mean(1.5, &mut rng) - 50.0).abs() < 2.0);
        assert_eq!(mean(2.5, &mut rng), 0.0);
    }

    #[test]
    fn invalid_configs_are_rejected() {
        assert!(LossConfig::new(1.5).validate().is_err());
        let unordered = LossConfig {
            steps: vec![
                LossStep {
                    at_secs: 3.0,
                    packet_loss: 0.1,
                    ramp: false,
                },
                LossStep {
                    at_secs: 1.0,
                    packet_loss: 0.1,
                    ramp: false,
                },
            ],
            ..LossConfig::new(0.0)
        };
        assert!(unordered.validate().is_err());
        let bad_bursts = LossConfig {
            bursts: Some(Bursts {
                good_secs: 0.0,
                bad_secs: 1.0,
                bad_loss: 0.5,
                scope: BurstScope::Node,
            }),
            ..LossConfig::new(0.0)
        };
        assert!(bad_bursts.validate().is_err());
    }
}
