// Copyright (c) Mysten Labs, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Congestion control of the pull: a retry timeout from the measured response times, and a
//! window of references in flight that follows the queueing delay of the blocks arriving
//! (see [`super::queueing`]). A replica's pull answers
//! queue behind everything else on its downlink, so a fixed timer that fires before they arrive
//! asks again, and the duplicates lengthen the queue further. Timeouts do not shrink the window:
//! loss alone causes them, and a window that shrank on loss would starve a lossy replica.

use std::time::Duration;

use crate::config::AdaptivePull;

pub struct PullControl {
    config: AdaptivePull,
    /// Smoothed response time and its mean deviation, once sampled.
    srtt: Option<Duration>,
    rttvar: Duration,
    /// References that may be in flight at once; whether it has not shrunk yet.
    window: f64,
    slow_start: bool,
    /// When the current epoch started: the window changes once an epoch, which lasts the
    /// smoothed response time.
    epoch_start: Duration,
}

impl PullControl {
    pub fn new(config: AdaptivePull) -> Self {
        Self {
            window: config.initial_window as f64,
            slow_start: true,
            srtt: None,
            rttvar: Duration::ZERO,
            epoch_start: Duration::ZERO,
            config,
        }
    }

    /// The retry timeout: the smoothed response time and its mean deviations, within bounds.
    pub fn rto(&self) -> Duration {
        let rto = match self.srtt {
            Some(srtt) => srtt + self.config.deviations * self.rttvar,
            None => Duration::from_millis(self.config.initial_rto_ms),
        };
        rto.clamp(
            Duration::from_millis(self.config.min_rto_ms),
            Duration::from_millis(self.config.max_rto_ms),
        )
    }

    /// The wait after the `tries`-th request for a block before the next: the timeout,
    /// doubled for each request after the first `backoff_after`.
    pub fn retry_after(&self, tries: u32, backoff_after: u32) -> Duration {
        let doublings = tries.saturating_sub(backoff_after.max(1)).min(20);
        (self.rto() * (1u32 << doublings)).min(Duration::from_millis(self.config.max_rto_ms))
    }

    /// References that may be in flight.
    pub fn window(&self) -> usize {
        self.window as usize
    }

    /// A requested block arrived `response_time` after its only request; `None` when it was
    /// requested more than once (whose response time is ambiguous).
    pub fn arrived(&mut self, response_time: Option<Duration>) {
        let Some(sample) = response_time else {
            return;
        };
        match self.srtt {
            None => {
                self.srtt = Some(sample);
                self.rttvar = sample / 2;
            }
            Some(srtt) => {
                self.rttvar = (self.rttvar * 3 + srtt.abs_diff(sample)) / 4;
                self.srtt = Some((srtt * 7 + sample) / 8);
            }
        }
    }

    /// At `now`, end the epoch if it has lasted the smoothed response time, adjusting the
    /// window by `queueing`, the mean queueing delay of the blocks that arrived in it (`None`
    /// when none did, which leaves the window as it is).
    pub fn tick(&mut self, now: Duration, queueing: impl FnOnce() -> Option<Duration>) {
        let epoch = self.srtt.unwrap_or_else(|| self.rto());
        if now < self.epoch_start + epoch {
            return;
        }
        self.epoch_start = now;
        let Some(queueing) = queueing() else {
            return;
        };
        let config = &self.config;
        if queueing > Duration::from_millis(config.queue_target_ms) {
            self.slow_start = false;
            self.window *= config.decrease;
        } else if self.slow_start {
            self.window *= 2.0;
        } else {
            self.window += config.initial_window as f64;
        }
        self.window = self
            .window
            .clamp(config.min_window as f64, config.max_window as f64);
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::PullControl;
    use crate::config::AdaptivePull;

    fn ms(x: u64) -> Duration {
        Duration::from_millis(x)
    }

    /// Ticks every 10 ms from `from` for `count` ticks, each epoch seeing `queueing`.
    fn run(control: &mut PullControl, from: Duration, queueing: Duration, count: u64) -> Duration {
        for i in 0..count {
            control.tick(from + ms(10 * i), || Some(queueing));
        }
        from + ms(10 * count)
    }

    #[test]
    fn the_timeout_follows_the_response_times() {
        let mut control = PullControl::new(AdaptivePull::default());
        assert_eq!(control.rto(), ms(AdaptivePull::default().initial_rto_ms));
        for _ in 0..50 {
            control.arrived(Some(ms(2000)));
        }
        let rto = control.rto();
        assert!(rto >= ms(2000) && rto < ms(2200), "rto {rto:?}");
        // Retried requests give no sample.
        control.arrived(None);
        assert_eq!(control.rto(), rto);
        assert_eq!(control.retry_after(2, 1), (rto * 2).min(ms(10_000)));
        assert_eq!(control.retry_after(2, 3), rto);
        assert_eq!(control.retry_after(4, 3), rto * 2);
    }

    #[test]
    fn without_queueing_the_window_grows() {
        let mut control = PullControl::new(AdaptivePull::default());
        control.arrived(Some(ms(100)));
        let start = control.window();
        run(&mut control, ms(0), ms(5), 100);
        assert!(control.window() >= 8 * start, "window {}", control.window());
    }

    #[test]
    fn queueing_shrinks_the_window_and_its_end_grows_it_again() {
        let config = AdaptivePull::default();
        let mut control = PullControl::new(config.clone());
        control.arrived(Some(ms(100)));
        let now = run(&mut control, ms(0), ms(5), 50);
        let grown = control.window();
        let now = run(&mut control, now, ms(400), 200);
        let shrunk = control.window();
        assert!(shrunk < grown / 2, "{grown} -> {shrunk}");
        // The queue drains: past slow start, the window grows one request at a time.
        run(&mut control, now, ms(5), 100);
        assert!(
            control.window() > shrunk,
            "{shrunk} -> {}",
            control.window()
        );
        assert!(control.window() <= shrunk + 11 * config.initial_window);
    }

    #[test]
    fn an_epoch_without_arrivals_leaves_the_window() {
        let mut control = PullControl::new(AdaptivePull::default());
        let start = control.window();
        for i in 0..100 {
            control.tick(ms(100 * i), || None);
        }
        assert_eq!(control.window(), start);
    }

    #[test]
    fn the_window_stays_within_its_bounds() {
        let config = AdaptivePull::default();
        let mut control = PullControl::new(config.clone());
        control.arrived(Some(ms(100)));
        run(&mut control, ms(0), ms(1_000), 1_000);
        assert_eq!(control.window(), config.min_window);
        let mut control = PullControl::new(config.clone());
        control.arrived(Some(ms(100)));
        run(&mut control, ms(0), ms(0), 5_000);
        assert_eq!(control.window(), config.max_window);
    }
}
