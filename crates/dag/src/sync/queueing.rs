// Copyright (c) Mysten Labs, Inc.
// SPDX-License-Identifier: Apache-2.0

//! The queueing delay a replica's blocks meet on the way to it, from the send times their
//! senders stamp on them (as LEDBAT does). For each peer, the least one-way delay over a
//! sliding period is its base, which cancels the offset between the two clocks; a block's
//! delay above its sender's base has been spent in queues. The first blocks after a connection
//! opens, its downlink still empty, give a true base even to a replica that has just restarted.

use std::{sync::Mutex, time::Duration};

use crate::authority::Authority;

pub struct QueueingMonitor {
    /// How long a peer's least one-way delay is remembered.
    period: Duration,
    state: Mutex<State>,
}

struct State {
    /// For each peer, its least one-way delay (in ns, signed: the clocks may differ) in the
    /// current and the previous half of the period, and when the current half started.
    bases: Vec<([Option<i128>; 2], Duration)>,
    /// The queueing delay of the blocks observed since the last take, summed, and their count.
    sum: Duration,
    count: u32,
}

impl QueueingMonitor {
    pub fn new(committee_size: usize, period: Duration) -> Self {
        Self {
            period,
            state: Mutex::new(State {
                bases: vec![([None, None], Duration::ZERO); committee_size],
                sum: Duration::ZERO,
                count: 0,
            }),
        }
    }

    /// A block from `peer` stamped `sent_at` by the peer's clock arrived at `now` by ours.
    pub fn observe(&self, peer: Authority, now: Duration, sent_at: Duration) {
        let delay = now.as_nanos() as i128 - sent_at.as_nanos() as i128;
        let mut state = self.state.lock().expect("queueing monitor poisoned");
        let Some((base, since)) = state.bases.get_mut(peer.index()) else {
            return;
        };
        if now >= *since + self.period / 2 {
            *base = [None, base[0]];
            *since = now;
        }
        base[0] = Some(base[0].map_or(delay, |least| least.min(delay)));
        let least = base.iter().flatten().min().copied().expect("just set");
        let queueing = Duration::from_nanos((delay - least).max(0) as u64);
        state.sum += queueing;
        state.count += 1;
    }

    /// The mean queueing delay of the blocks observed since the last take, if any were.
    pub fn take_mean(&self) -> Option<Duration> {
        let mut state = self.state.lock().expect("queueing monitor poisoned");
        let mean = (state.count > 0).then(|| state.sum / state.count);
        state.sum = Duration::ZERO;
        state.count = 0;
        mean
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::QueueingMonitor;
    use crate::authority::Authority;

    fn ms(x: u64) -> Duration {
        Duration::from_millis(x)
    }

    #[test]
    fn the_delay_above_each_peers_least_is_queueing() {
        let monitor = QueueingMonitor::new(2, ms(60_000));
        assert_eq!(monitor.take_mean(), None);
        // Peer 0's clock runs 5 s ahead of ours; peer 1's 2 s behind. Both cancel.
        let ahead = |t: u64| ms(t + 5_000);
        let behind = |t: u64| ms(t.saturating_sub(2_000));
        monitor.observe(Authority::from(0usize), ms(10_050), ahead(10_000));
        monitor.observe(Authority::from(1usize), ms(10_070), behind(10_000));
        assert_eq!(monitor.take_mean(), Some(ms(0)));
        // Then blocks wait 300 ms and 500 ms in queues.
        monitor.observe(Authority::from(0usize), ms(11_350), ahead(11_000));
        monitor.observe(Authority::from(1usize), ms(11_570), behind(11_000));
        assert_eq!(monitor.take_mean(), Some(ms(400)));
    }

    #[test]
    fn a_base_is_forgotten_after_its_period() {
        let monitor = QueueingMonitor::new(1, ms(10_000));
        let peer = Authority::from(0usize);
        monitor.observe(peer, ms(100), ms(50));
        // A queue that lasts longer than the period becomes the base.
        for t in (1_000..30_000).step_by(1_000) {
            monitor.observe(peer, ms(t + 550), ms(t));
        }
        monitor.take_mean();
        monitor.observe(peer, ms(31_550), ms(31_000));
        assert_eq!(monitor.take_mean(), Some(ms(0)));
    }
}
