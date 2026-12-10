// Copyright (c) Mysten Labs, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Adaptive coding (see [`crate::config::AdaptiveCoding`]): a replica's estimate of the loss on
//! its incoming links, the reports replicas exchange, the margin control, and the share of a
//! receiver's symbols each sender sends.

use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::{
    authority::Authority,
    block::{BlockReference, RoundNumber},
    config::AdaptiveCoding,
    sync::coding::poisson_q999,
};

/// The bytes a report adds to each packet that carries it.
pub const REPORT_BYTES: usize = 2;

/// A replica's estimate of its incoming loss and the margin it asks for: the loss in units of
/// 1/4000 (10 bits, at most 0.25) and the margin in halves (6 bits, at most 31.5).
#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq, Default)]
pub struct Report(u16);

impl Report {
    pub fn new(loss: f64, margin: f64) -> Self {
        let loss = (loss.clamp(0.0, 0.25) * 4000.0).round() as u16;
        let margin = (margin * 2.0).ceil().clamp(0.0, 63.0) as u16;
        Self(loss | margin << 10)
    }

    pub fn loss(self) -> f64 {
        (self.0 & 0x3ff) as f64 / 4000.0
    }

    pub fn margin(self) -> f64 {
        (self.0 >> 10) as f64 / 2.0
    }
}

/// A replica's loss estimate, margin, and the newest report of each peer.
pub struct Loss {
    params: AdaptiveCoding,
    /// Fragments lost and expected, decayed, for the fast and the slow estimate.
    lost: [f64; 2],
    expected: [f64; 2],
    at: Duration,
    reset_at: Duration,
    margin: f64,
    missed: bool,
    quorum_round: RoundNumber,
    reports: Vec<Option<Report>>,
    /// For each author, the highest round of its pushes counted, and its previous block when
    /// none of that had arrived by then.
    pushes: Vec<(RoundNumber, Option<BlockReference>)>,
    /// For each author, when a push from it last arrived.
    heard: Vec<Option<Duration>>,
}

impl Loss {
    pub fn new(n: usize, params: AdaptiveCoding, margin: f64) -> Self {
        Self {
            margin: margin.clamp(params.margin_min, params.margin_max),
            params,
            lost: [0.0; 2],
            expected: [0.0; 2],
            at: Duration::ZERO,
            reset_at: Duration::ZERO,
            missed: false,
            quorum_round: 0,
            reports: vec![None; n],
            pushes: vec![(0, None); n],
            heard: vec![None; n],
        }
    }

    fn rates(&self) -> (f64, f64) {
        let (a, b) = (self.params.prior_lost, self.params.prior_received);
        let rate = |i: usize| (self.lost[i] + a) / (self.expected[i] + a + b);
        (rate(0), rate(1))
    }

    /// The standard error of the fast estimate, were the loss `rate`.
    fn error(&self, rate: f64) -> f64 {
        let weight = self.expected[0] + self.params.prior_lost + self.params.prior_received;
        (rate * (1.0 - rate) / weight).sqrt()
    }

    /// Count `lost` of `expected` fragments at `now`.
    pub fn observe(&mut self, now: Duration, expected: u64, lost: u64) {
        let elapsed = now.saturating_sub(self.at).as_secs_f64();
        let taus = [self.params.fast_ms, self.params.slow_ms];
        for (i, tau) in taus.into_iter().enumerate() {
            let w = (-elapsed * 1000.0 / tau as f64).exp();
            self.lost[i] = self.lost[i] * w + lost as f64;
            self.expected[i] = self.expected[i] * w + expected as f64;
        }
        self.at = now;
        // A change of loss: the slow estimate forgets what came before it.
        let (fast, slow) = self.rates();
        let quiet = Duration::from_millis(3 * self.params.fast_ms);
        if now.saturating_sub(self.reset_at) > quiet
            && (fast - slow).abs() > self.params.reset * self.error(slow)
        {
            self.lost[1] = 0.0;
            self.expected[1] = 0.0;
            self.reset_at = now;
        }
    }

    /// The loss estimate: the slow one, or the fast one when it exceeds the slow one by more
    /// than `gate` standard errors.
    pub fn estimate(&self) -> f64 {
        let (fast, slow) = self.rates();
        if fast > slow + self.params.gate * self.error(slow) {
            fast
        } else {
            slow
        }
    }

    /// A push of `reference` from its author arrived, `received` of its `count` fragments;
    /// `previous` is the author's previous block, when the push is whole. A push lost whole shows
    /// no fragment: when none of an author's previous block has arrived by its next push, that
    /// block counts as one fragment lost, since a block of several packets is almost never lost
    /// whole.
    pub fn pushed(
        &mut self,
        now: Duration,
        reference: BlockReference,
        count: u16,
        received: u16,
        previous: Option<BlockReference>,
    ) {
        let lost = count.saturating_sub(received) as u64;
        self.heard[reference.authority.index()] = Some(now);
        let (last, pending) = self.pushes[reference.authority.index()];
        if pending == Some(reference) {
            self.pushes[reference.authority.index()].1 = None;
            self.observe(now, count as u64, lost);
            return;
        }
        if reference.round <= last {
            return;
        }
        if pending.is_some() {
            self.observe(now, 1, 1);
        }
        self.observe(now, count as u64, lost);
        let pending = previous.filter(|p| last > 0 && p.round > last);
        self.pushes[reference.authority.index()] = (reference.round, pending);
    }

    /// This replica's report.
    pub fn report(&self) -> Report {
        Report::new(self.estimate(), self.margin)
    }

    /// Keep `from`'s newest report.
    pub fn hear(&mut self, from: Authority, report: Report) {
        if let Some(slot) = self.reports.get_mut(from.index()) {
            *slot = Some(report);
        }
    }

    /// The loss and margin to plan for at `to`: its newest report, with this replica's own
    /// estimate as a floor on the loss, since a change of loss across the network reaches this
    /// estimate before `to`'s report arrives; the loss at most `loss_cap`.
    pub fn plan_for(&self, to: Authority) -> (f64, f64) {
        let (loss, margin) = match self.reports.get(to.index()).copied().flatten() {
            Some(report) => (report.loss(), report.margin()),
            None => {
                let (a, b) = (self.params.prior_lost, self.params.prior_received);
                (a / (a + b), self.margin)
            }
        };
        (loss.max(self.estimate()).min(self.params.loss_cap), margin)
    }

    /// A block that symbols covered was pulled at its first try: the symbols were too few.
    pub fn miss(&mut self) {
        self.missed = true;
    }

    /// The quorum round is `round`: when it advances, the margin rises after a miss and falls
    /// slowly otherwise.
    pub fn quorum(&mut self, round: RoundNumber) {
        if round <= self.quorum_round {
            return;
        }
        let p = &self.params;
        self.margin = if self.missed {
            (self.margin * p.margin_up).min(p.margin_max)
        } else {
            (self.margin - p.margin_down).max(p.margin_min)
        };
        self.missed = false;
        self.quorum_round = round;
    }

    pub fn margin(&self) -> f64 {
        self.margin
    }

    /// The peers other than `me` a push arrived from within `live_ms` of `now`, as an estimate
    /// of how many replicas send symbols to each receiver; `fallback` when there are none.
    pub fn live(&self, now: Duration, me: Authority, fallback: usize) -> usize {
        let window = Duration::from_millis(self.params.live_ms);
        let live = self
            .heard
            .iter()
            .enumerate()
            .filter(|(i, at)| {
                *i != me.index() && at.is_some_and(|at| now.saturating_sub(at) <= window)
            })
            .count();
        if live == 0 { fallback } else { live }
    }
}

/// The symbols a sender sends a receiver, of a batch over `fragments` fragments: its share,
/// as one of `live` senders, of the `(q999(loss · fragments) + margin) / (1 − loss)` the
/// receiver needs. The fraction left over is sent by the senders whose `position` relative to
/// the receiver (0 to `positions - 1`) falls in a share of the positions that rotates with
/// `offset`, so that the receiver gets the total, on average when some positions are not live.
pub fn share(
    loss: f64,
    margin: f64,
    fragments: usize,
    position: usize,
    positions: usize,
    live: usize,
    offset: u64,
) -> u64 {
    if positions == 0 || live == 0 {
        return 0;
    }
    let need = (poisson_q999(loss * fragments as f64) as f64 + margin) / (1.0 - loss);
    let x = need / live as f64;
    let whole = x.floor();
    let turn = (position as u64 + positions as u64 - offset % positions as u64) % positions as u64;
    whole as u64 + u64::from((turn as f64) < (x - whole) * positions as f64)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn reference(author: u64, round: RoundNumber) -> BlockReference {
        BlockReference::new_test(author, round)
    }

    /// Fragments arriving at a steady loss, a block of `count` every 10 ms.
    fn feed(loss: &mut Loss, from_ms: u64, to_ms: u64, rate: f64, seed: &mut u64) {
        for t in (from_ms..to_ms).step_by(10) {
            let mut lost = 0;
            for _ in 0..50 {
                *seed = seed
                    .wrapping_mul(6364136223846793005)
                    .wrapping_add(1442695040888963407);
                if ((*seed >> 33) as f64 / (1u64 << 31) as f64) < rate {
                    lost += 1;
                }
            }
            loss.observe(Duration::from_millis(t), 50, lost);
        }
    }

    #[test]
    fn the_estimate_follows_a_steady_loss_and_a_step() {
        let mut loss = Loss::new(4, AdaptiveCoding::default(), 3.0);
        let mut seed = 1;
        feed(&mut loss, 0, 5_000, 0.001, &mut seed);
        assert!(loss.estimate() < 0.003, "{}", loss.estimate());
        // A step to 5%: the fast estimate is taken within a few of its time constants.
        feed(&mut loss, 5_000, 5_500, 0.05, &mut seed);
        assert!(
            (0.03..0.07).contains(&loss.estimate()),
            "{}",
            loss.estimate()
        );
        // And back: the slow estimate restarts, so the estimate falls within a second or so.
        feed(&mut loss, 5_500, 7_000, 0.001, &mut seed);
        assert!(loss.estimate() < 0.005, "{}", loss.estimate());
    }

    #[test]
    fn a_report_round_trips_to_its_resolution() {
        let report = Report::new(0.0123, 2.3);
        assert!((report.loss() - 0.0123).abs() <= 1.0 / 8000.0);
        assert_eq!(report.margin(), 2.5);
        assert_eq!(Report::new(0.9, 99.0).loss(), 0.25);
        assert_eq!(Report::new(0.9, 99.0).margin(), 31.5);
    }

    #[test]
    fn a_push_lost_whole_counts_once_the_next_arrives() {
        let mut loss = Loss::new(4, AdaptiveCoding::default(), 3.0);
        let now = Duration::from_millis(10);
        loss.pushed(now, reference(1, 1), 2, 2, Some(reference(1, 0)));
        loss.pushed(now, reference(1, 2), 2, 2, Some(reference(1, 1)));
        assert_eq!(loss.expected[0].round(), 4.0);
        // Round 3 is lost whole; round 4 names it as its previous block.
        loss.pushed(now, reference(1, 4), 2, 2, Some(reference(1, 3)));
        assert_eq!(loss.lost[0].round(), 0.0);
        loss.pushed(now, reference(1, 5), 2, 1, Some(reference(1, 4)));
        assert_eq!((loss.lost[0].round(), loss.expected[0].round()), (2.0, 9.0));
        // A late copy is not counted again.
        loss.pushed(now, reference(1, 2), 2, 2, None);
        assert_eq!(loss.expected[0].round(), 9.0);
    }

    #[test]
    fn the_senders_shares_add_to_what_the_receiver_needs() {
        for (loss, margin, fragments) in [(0.01, 3.0, 350), (0.05, 1.0, 900), (0.001, 2.5, 20)] {
            let senders = 49;
            let need = (poisson_q999(loss * fragments as f64) as f64 + margin) / (1.0 - loss);
            for offset in [0, 7, 100] {
                let total: u64 = (0..senders)
                    .map(|position| {
                        share(loss, margin, fragments, position, senders, senders, offset)
                    })
                    .sum();
                assert!((total as f64 - need).abs() <= 1.0, "{total} for {need}");
            }
        }
    }

    #[test]
    fn the_margin_rises_after_a_miss_and_falls_slowly() {
        let params = AdaptiveCoding {
            margin_min: 1.0,
            ..Default::default()
        };
        let mut loss = Loss::new(4, params, 3.0);
        loss.miss();
        loss.quorum(1);
        assert_eq!(loss.margin(), 6.0);
        loss.quorum(1);
        assert_eq!(loss.margin(), 6.0);
        loss.quorum(2);
        assert!((loss.margin() - 5.95).abs() < 1e-9);
    }
}
