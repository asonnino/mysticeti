// Copyright (c) Mysten Labs, Inc.
// SPDX-License-Identifier: Apache-2.0

//! A TCP-like link: each direction of a link is one ordered byte stream, cut into segments of
//! one packet each. A lost segment is sent again, after RACK loss detection (a later segment
//! was delivered), a tail loss probe or a retransmission timeout, and every byte behind it waits
//! for it (head-of-line blocking). A congestion window, with slow start, CUBIC growth, a
//! reduction per loss episode and a restart after idle, bounds the segments in flight.
//!
//! The path is FIFO: segments and acknowledgements keep their order despite jitter, so the only
//! losses are drops (by the loss model or a full downlink). Acknowledgements are never lost, take
//! the link's latency, and do not use the uplinks.

use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    fmt::Debug,
    sync::Arc,
    time::Duration,
};

use dag::context::Ctx;
use serde::{Deserialize, Serialize};
use tokio::{select, sync::mpsc};

use crate::{
    context::SimulatorContext, executor::Sleep, latency::LinkLatency, loss::LinkLoss,
    uplink::Uplink,
};

/// Bytes of the length frame in front of each message in the stream.
const LENGTH_FRAME: u64 = 4;

/// Parameters of every TCP-like link; the defaults follow Linux.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
#[serde(default)]
pub struct TcpConfig {
    /// Initial congestion window, in segments.
    pub initial_window: u64,
    /// Floor of the retransmission timeout, also the extra wait of a probe with one segment
    /// out (the receiver may delay its acknowledgement).
    pub min_rto_ms: u64,
    /// Retransmission timeout before the first RTT sample.
    pub initial_rto_ms: u64,
    pub max_rto_ms: u64,
    /// Bytes written and not yet acknowledged beyond which the link takes no new message.
    pub send_buffer_bytes: u64,
    /// After an idle period longer than the timeout, the window halves per timeout elapsed,
    /// down to the initial window.
    pub slow_start_after_idle: bool,
    /// CUBIC's multiplicative decrease.
    pub beta: f64,
    /// CUBIC's scaling constant, for a window in segments and time in seconds.
    pub cubic_c: f64,
    /// Largest congestion window, in segments (the receive window).
    pub max_window: u64,
}

impl Default for TcpConfig {
    fn default() -> Self {
        Self {
            initial_window: 10,
            min_rto_ms: 200,
            initial_rto_ms: 1000,
            max_rto_ms: 120_000,
            send_buffer_bytes: 4 << 20,
            slow_start_after_idle: true,
            beta: 0.7,
            cubic_c: 0.4,
            max_window: 4096,
        }
    }
}

impl TcpConfig {
    pub fn validate(&self) -> Result<(), String> {
        if self.initial_window == 0 || self.max_window < self.initial_window {
            return Err("tcp windows must satisfy 0 < initial_window <= max_window".to_string());
        }
        if !(self.beta > 0.0 && self.beta < 1.0 && self.cubic_c.is_finite() && self.cubic_c > 0.0) {
            return Err("tcp beta must lie in (0, 1) and cubic_c be positive".to_string());
        }
        if self.min_rto_ms == 0 || self.min_rto_ms > self.max_rto_ms {
            return Err("tcp timeouts must satisfy 0 < min_rto_ms <= max_rto_ms".to_string());
        }
        if self.send_buffer_bytes == 0 {
            return Err("tcp send buffer must be positive".to_string());
        }
        Ok(())
    }
}

fn ms(x: u64) -> Duration {
    Duration::from_millis(x)
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum State {
    InFlight,
    /// Delivered, acknowledged selectively.
    Sacked,
    /// Lost, waiting to be sent again.
    Lost,
}

#[derive(Debug)]
struct Segment {
    bytes: u64,
    /// Stream offset just past the segment.
    end: u64,
    /// Time of its last transmission.
    sent: Duration,
    /// Order of its last transmission among all transmissions.
    xmit: u64,
    retransmitted: bool,
    state: State,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Timer {
    Probe,
    Retransmit,
}

/// A segment to put on the wire.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) struct Transmission {
    pub seq: u64,
    pub bytes: u64,
    pub end: u64,
}

/// The sending end of a connection.
pub(crate) struct Sender {
    config: TcpConfig,
    mss: u64,
    written: u64,
    segmented: u64,
    acked: u64,
    una: u64,
    next: u64,
    /// Segments `una..next`.
    segments: VecDeque<Segment>,
    lost: BTreeSet<u64>,
    in_flight: u64,
    cwnd: f64,
    ssthresh: f64,
    /// In loss recovery until `una` reaches this sequence number.
    recovery: Option<u64>,
    srtt: Option<Duration>,
    rttvar: Duration,
    min_rtt: Option<Duration>,
    backoff: u32,
    /// Latest transmission delivered, and the RTT it measured.
    rack_xmit: u64,
    rack_rtt: Duration,
    xmits: u64,
    last_send: Option<Duration>,
    probe_sent: bool,
    /// The next transmission may ignore the window (a tail loss probe).
    probe_allowed: bool,
    timer: Option<(Duration, Timer)>,
    reorder: Option<Duration>,
    max_in_flight: u64,
    w_max: f64,
    epoch: Option<Duration>,
    k: f64,
    w_est: f64,
}

impl Sender {
    pub fn new(config: TcpConfig, mss: u64) -> Self {
        let cwnd = config.initial_window as f64;
        Self {
            config,
            mss,
            written: 0,
            segmented: 0,
            acked: 0,
            una: 0,
            next: 0,
            segments: VecDeque::new(),
            lost: BTreeSet::new(),
            in_flight: 0,
            cwnd,
            ssthresh: f64::INFINITY,
            recovery: None,
            srtt: None,
            rttvar: Duration::ZERO,
            min_rtt: None,
            backoff: 0,
            rack_xmit: 0,
            rack_rtt: Duration::ZERO,
            xmits: 0,
            last_send: None,
            probe_sent: false,
            probe_allowed: false,
            timer: None,
            reorder: None,
            max_in_flight: 0,
            w_max: cwnd,
            epoch: None,
            k: 0.0,
            w_est: cwnd,
        }
    }

    /// Append `bytes` to the stream; the stream offset just past them.
    pub fn write(&mut self, bytes: u64) -> u64 {
        self.written += bytes;
        self.written
    }

    /// Bytes written and not yet acknowledged.
    pub fn buffered(&self) -> u64 {
        self.written - self.acked
    }

    /// Whether every byte written has been acknowledged.
    pub fn idle(&self) -> bool {
        self.acked == self.written
    }

    fn rto(&self) -> Duration {
        let floor = ms(self.config.min_rto_ms);
        let base = match self.srtt {
            None => ms(self.config.initial_rto_ms),
            Some(srtt) => srtt + (4 * self.rttvar).max(floor),
        };
        let max = ms(self.config.max_rto_ms);
        base.saturating_mul(1 << self.backoff.min(16)).min(max)
    }

    fn window(&self) -> u64 {
        (self.cwnd.floor() as u64).max(1)
    }

    /// The next segment to send at `now`, if the window allows one.
    pub fn transmit(&mut self, now: Duration) -> Option<Transmission> {
        let probe = self.probe_allowed;
        if let Some(&seq) = self.lost.first() {
            if self.in_flight >= self.window() && !probe {
                return None;
            }
            self.lost.remove(&seq);
            let xmit = self.next_xmit();
            let segment = &mut self.segments[(seq - self.una) as usize];
            segment.state = State::InFlight;
            segment.sent = now;
            segment.xmit = xmit;
            segment.retransmitted = true;
            let transmission = Transmission {
                seq,
                bytes: segment.bytes,
                end: segment.end,
            };
            self.sent(now);
            return Some(transmission);
        }
        if self.segmented == self.written {
            return None;
        }
        if self.segments.is_empty() {
            self.restart_after_idle(now);
        }
        if self.in_flight >= self.window() && !probe {
            return None;
        }
        let bytes = (self.written - self.segmented).min(self.mss);
        self.segmented += bytes;
        let seq = self.next;
        self.next += 1;
        let xmit = self.next_xmit();
        self.segments.push_back(Segment {
            bytes,
            end: self.segmented,
            sent: now,
            xmit,
            retransmitted: false,
            state: State::InFlight,
        });
        self.sent(now);
        Some(Transmission {
            seq,
            bytes,
            end: self.segmented,
        })
    }

    fn next_xmit(&mut self) -> u64 {
        self.xmits += 1;
        self.xmits
    }

    fn sent(&mut self, now: Duration) {
        self.in_flight += 1;
        self.max_in_flight = self.max_in_flight.max(self.in_flight);
        self.last_send = Some(now);
        self.probe_allowed = false;
        if self.timer.is_none() {
            self.arm(now);
        }
    }

    fn restart_after_idle(&mut self, now: Duration) {
        let Some(last) = self.last_send else { return };
        if !self.config.slow_start_after_idle {
            return;
        }
        let rto = self.rto();
        let restart = (self.config.initial_window as f64).min(self.cwnd);
        let mut idle = now.saturating_sub(last);
        if idle <= rto {
            return;
        }
        self.ssthresh = self.ssthresh.max(0.75 * self.cwnd);
        while idle > rto && self.cwnd > restart {
            self.cwnd /= 2.0;
            idle -= rto;
        }
        self.cwnd = self.cwnd.max(restart);
        self.epoch = None;
    }

    fn arm(&mut self, now: Duration) {
        if self.segments.is_empty() {
            self.timer = None;
            return;
        }
        if !self.probe_sent
            && self.recovery.is_none()
            && self.backoff == 0
            && let Some(srtt) = self.srtt
        {
            let extra = if self.in_flight == 1 {
                ms(self.config.min_rto_ms)
            } else {
                ms(2)
            };
            let pto = (2 * srtt + extra).min(self.rto());
            self.timer = Some((now + pto, Timer::Probe));
            return;
        }
        self.timer = Some((now + self.rto(), Timer::Retransmit));
    }

    /// An acknowledgement of every segment below `cum` and of the segments `sacked`.
    pub fn on_ack(&mut self, now: Duration, cum: u64, sacked: &[u64]) {
        let prior = self.una;
        // (transmission order, time sent, retransmitted) of each segment newly delivered.
        let mut delivered: Vec<(u64, Duration, bool)> = Vec::new();
        while self.una < cum {
            let segment = self.segments.pop_front().expect("acknowledged beyond sent");
            let seq = self.una;
            self.una += 1;
            self.acked = segment.end;
            match segment.state {
                State::InFlight => self.in_flight -= 1,
                State::Lost => {
                    self.lost.remove(&seq);
                }
                State::Sacked => continue,
            }
            delivered.push((segment.xmit, segment.sent, segment.retransmitted));
        }
        for &seq in sacked {
            if seq < self.una || seq >= self.next {
                continue;
            }
            let segment = &mut self.segments[(seq - self.una) as usize];
            match segment.state {
                State::InFlight => self.in_flight -= 1,
                State::Lost => {
                    self.lost.remove(&seq);
                }
                State::Sacked => continue,
            }
            segment.state = State::Sacked;
            delivered.push((segment.xmit, segment.sent, segment.retransmitted));
        }
        let mut sample: Option<(u64, Duration)> = None;
        for &(xmit, sent, retransmitted) in &delivered {
            if xmit > self.rack_xmit {
                self.rack_xmit = xmit;
                self.rack_rtt = now.saturating_sub(sent);
            }
            if !retransmitted && sample.is_none_or(|(x, _)| xmit > x) {
                sample = Some((xmit, now.saturating_sub(sent)));
            }
        }
        if let Some((_, rtt)) = sample {
            self.measure(rtt);
        }
        if self.una > prior {
            self.backoff = 0;
            self.probe_sent = false;
        }
        if self.recovery.is_some_and(|point| self.una >= point) {
            self.recovery = None;
        }
        self.detect_losses(now);
        if !delivered.is_empty() && self.recovery.is_none() && self.cwnd_limited() {
            self.grow(now, delivered.len() as f64);
        }
        self.max_in_flight = self.in_flight;
        if self.segments.is_empty() {
            self.timer = None;
            self.reorder = None;
        } else if self.una > prior || self.timer.is_none() {
            self.arm(now);
        }
    }

    fn measure(&mut self, rtt: Duration) {
        match self.srtt {
            None => {
                self.srtt = Some(rtt);
                self.rttvar = rtt / 2;
            }
            Some(srtt) => {
                self.rttvar = (3 * self.rttvar + srtt.abs_diff(rtt)) / 4;
                self.srtt = Some((7 * srtt + rtt) / 8);
            }
        }
        self.min_rtt = Some(self.min_rtt.map_or(rtt, |m| m.min(rtt)));
    }

    fn cwnd_limited(&self) -> bool {
        if self.cwnd < self.ssthresh {
            2 * self.max_in_flight >= self.window()
        } else {
            self.max_in_flight >= self.window()
        }
    }

    fn grow(&mut self, now: Duration, acked: f64) {
        let max = self.config.max_window as f64;
        if self.cwnd < self.ssthresh {
            self.cwnd = (self.cwnd + acked).min(max);
            return;
        }
        let (c, beta) = (self.config.cubic_c, self.config.beta);
        let epoch = *self.epoch.get_or_insert_with(|| {
            if self.w_max <= self.cwnd {
                self.k = 0.0;
                self.w_max = self.cwnd;
            } else {
                self.k = ((self.w_max - self.cwnd) / c).cbrt();
            }
            self.w_est = self.cwnd;
            now
        });
        let t = (now - epoch + self.min_rtt.unwrap_or_default()).as_secs_f64();
        let target = (c * (t - self.k).powi(3) + self.w_max).min(1.5 * self.cwnd);
        let mut cwnd = self.cwnd;
        if target > cwnd {
            cwnd += (target - cwnd) / cwnd * acked;
        } else {
            cwnd += 0.01 * acked / cwnd;
        }
        self.w_est += 3.0 * (1.0 - beta) / (1.0 + beta) * acked / self.cwnd;
        self.cwnd = cwnd.max(self.w_est).min(max);
    }

    /// RACK: a segment is lost once a segment sent after it has been delivered, and either
    /// three transmissions separate them or a quarter of the minimum RTT has passed beyond the
    /// RTT of the latest delivery.
    fn detect_losses(&mut self, now: Duration) {
        self.reorder = None;
        let window = self.min_rtt.unwrap_or_default() / 4;
        let mut newly = false;
        for (i, segment) in self.segments.iter_mut().enumerate() {
            if segment.state != State::InFlight || segment.xmit >= self.rack_xmit {
                continue;
            }
            let due = segment.sent + self.rack_rtt + window;
            if self.rack_xmit - segment.xmit >= 3 || now >= due {
                segment.state = State::Lost;
                self.in_flight -= 1;
                self.lost.insert(self.una + i as u64);
                newly = true;
            } else {
                self.reorder = Some(self.reorder.map_or(due, |r| r.min(due)));
            }
        }
        if newly {
            self.congestion(false);
        }
    }

    fn congestion(&mut self, timeout: bool) {
        if !timeout && self.recovery.is_some() {
            return;
        }
        if !(timeout && self.backoff > 1) {
            self.w_max = self.cwnd;
            self.ssthresh = (self.cwnd * self.config.beta).max(2.0);
        }
        self.cwnd = if timeout { 1.0 } else { self.ssthresh };
        self.recovery = Some(self.next);
        self.epoch = None;
    }

    /// When the sender next needs [`Self::on_deadline`].
    pub fn deadline(&self) -> Option<Duration> {
        match (self.timer.map(|(t, _)| t), self.reorder) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        }
    }

    pub fn on_deadline(&mut self, now: Duration) {
        if self.reorder.is_some_and(|t| t <= now) {
            self.detect_losses(now);
        }
        let Some((at, timer)) = self.timer else {
            return;
        };
        if at > now {
            return;
        }
        self.timer = None;
        match timer {
            Timer::Probe => self.probe(now),
            Timer::Retransmit => self.timeout(now),
        }
    }

    /// A tail loss probe: one segment regardless of the window, new data if any, else the last
    /// segment in flight again.
    fn probe(&mut self, now: Duration) {
        self.probe_sent = true;
        self.probe_allowed = true;
        if self.segmented == self.written
            && self.lost.is_empty()
            && let Some(i) = self
                .segments
                .iter()
                .rposition(|s| s.state == State::InFlight)
        {
            self.segments[i].state = State::Lost;
            self.in_flight -= 1;
            self.lost.insert(self.una + i as u64);
        }
        self.timer = Some((now + self.rto(), Timer::Retransmit));
    }

    fn timeout(&mut self, now: Duration) {
        self.backoff += 1;
        for (i, segment) in self.segments.iter_mut().enumerate() {
            if segment.state == State::InFlight {
                segment.state = State::Lost;
                self.in_flight -= 1;
                self.lost.insert(self.una + i as u64);
            }
        }
        self.congestion(true);
        self.reorder = None;
        self.timer = Some((now + self.rto(), Timer::Retransmit));
    }
}

/// The receiving end of a connection: segments in order.
#[derive(Default)]
pub(crate) struct Receiver {
    next: u64,
    /// Stream offset delivered in order.
    delivered: u64,
    out_of_order: BTreeMap<u64, u64>,
}

impl Receiver {
    /// Take segment `seq`, which ends at stream offset `end`; the cumulative acknowledgement.
    pub fn receive(&mut self, seq: u64, end: u64) -> u64 {
        if seq >= self.next {
            self.out_of_order.insert(seq, end);
        }
        while let Some(end) = self.out_of_order.remove(&self.next) {
            self.delivered = end;
            self.next += 1;
        }
        self.next
    }

    pub fn delivered(&self) -> u64 {
        self.delivered
    }
}

enum Event {
    /// Segments `(seq, end, bytes)` reach the receiver's downlink, in order; each that finds
    /// its buffer full is dropped.
    Arrive(Vec<(u64, u64, u64)>),
    /// The downlink has received them.
    Received(Vec<(u64, u64)>),
    /// An acknowledgement reaches the sender.
    Ack(u64, Vec<u64>),
}

/// A TCP-like link (see the module documentation): messages of `size` bytes each are written
/// to the stream, which leaves through the sender's `uplink` segment by segment, and reaches
/// the receiver's `downlink` after `link`'s latency; a segment that finds the downlink's buffer
/// full is dropped. A message is delivered once the stream up to its end is in order.
pub(crate) fn channel<T: Send + 'static + Debug>(
    config: TcpConfig,
    link: LinkLatency,
    uplink: Arc<Uplink>,
    downlink: Arc<Uplink>,
    loss: Option<LinkLoss>,
    size: fn(&T) -> u64,
) -> (mpsc::Sender<T>, mpsc::Receiver<T>) {
    let (buf_sender, mut buf_receiver) = mpsc::channel::<T>(16);
    let (sender, receiver) = mpsc::channel(16);
    SimulatorContext::spawn(async move {
        // A segment fills a packet with the uplink's length frame.
        let mss = uplink.packet_payload() - LENGTH_FRAME;
        let mut tcp = Sender::new(config.clone(), mss);
        let mut peer = Receiver::default();
        let mut messages: VecDeque<(u64, T)> = VecDeque::new();
        let mut events: BTreeMap<(Duration, u64), Event> = BTreeMap::new();
        let mut order = 0u64;
        let (mut data_due, mut ack_due) = (Duration::ZERO, Duration::ZERO);
        let mut timer: Option<(Sleep, Duration)> = None;
        let mut drain: Option<Sleep> = None;
        let mut open = true;
        loop {
            let now = SimulatorContext::time();
            if drain.is_none() {
                let mut burst = Vec::new();
                let mut departure = now;
                loop {
                    let wait = uplink.wait(now);
                    if !wait.is_zero() {
                        drain = Some(Sleep::new(wait));
                        break;
                    }
                    let Some(t) = tcp.transmit(now) else { break };
                    departure = uplink.send(now, t.bytes);
                    burst.push(t);
                }
                if !burst.is_empty() {
                    let mut due = departure + SimulatorContext::with_rng(|rng| link.sample(rng));
                    let mut lost = vec![false; burst.len()];
                    if let Some(loss) = &loss {
                        due += SimulatorContext::with_rng(|rng| loss.delay(now, rng));
                        lost = SimulatorContext::with_rng(|rng| {
                            loss.lost(now, burst.len() as u64, rng)
                        });
                    }
                    due = due.max(data_due);
                    data_due = due;
                    let arriving: Vec<_> = burst
                        .iter()
                        .zip(&lost)
                        .filter(|(_, lost)| !**lost)
                        .map(|(t, _)| t)
                        .collect();
                    if !arriving.is_empty() {
                        let segments = arriving.iter().map(|t| (t.seq, t.end, t.bytes)).collect();
                        order += 1;
                        events.insert((due, order), Event::Arrive(segments));
                    }
                }
            }
            if !open && events.is_empty() && tcp.idle() && messages.is_empty() {
                return;
            }
            let next = match (events.first_key_value().map(|(k, _)| k.0), tcp.deadline()) {
                (Some(a), Some(b)) => Some(a.min(b)),
                (a, b) => a.or(b),
            };
            if timer.as_ref().map(|(_, at)| *at) != next {
                timer = next.map(|at| (Sleep::new(at.saturating_sub(now)), at));
            }
            // Biased: an unbiased `select!` picks its branch from a process-seeded RNG.
            select! {
                biased;
                _ = async { (&mut timer.as_mut().expect("guarded").0).await },
                    if timer.is_some() =>
                {
                    timer = None;
                    let now = SimulatorContext::time();
                    while let Some(entry) = events.first_entry() {
                        if entry.key().0 > now {
                            break;
                        }
                        match entry.remove() {
                            Event::Arrive(segments) => {
                                let mut done = now;
                                let mut kept = Vec::new();
                                for (seq, end, bytes) in segments {
                                    if let Some(at) = downlink.receive(now, bytes, true) {
                                        done = at;
                                        kept.push((seq, end));
                                    }
                                }
                                if !kept.is_empty() {
                                    order += 1;
                                    events.insert((done.max(now), order), Event::Received(kept));
                                }
                            }
                            Event::Received(segments) => {
                                let mut cum = 0;
                                for &(seq, end) in &segments {
                                    cum = peer.receive(seq, end);
                                }
                                let latency = SimulatorContext::with_rng(|rng| link.sample(rng));
                                ack_due = (now + latency).max(ack_due);
                                let sacked = segments.iter().map(|(seq, _)| *seq).collect();
                                order += 1;
                                events.insert((ack_due, order), Event::Ack(cum, sacked));
                                while messages
                                    .front()
                                    .is_some_and(|(end, _)| *end <= peer.delivered())
                                {
                                    let (_, message) = messages.pop_front().expect("checked");
                                    // A full inbox blocks the loop: a stuck receiver stops the
                                    // link, as a closed receive window would.
                                    if sender.send(message).await.is_err() {
                                        return;
                                    }
                                }
                            }
                            Event::Ack(cum, sacked) => tcp.on_ack(now, cum, &sacked),
                        }
                    }
                    tcp.on_deadline(now);
                }
                _ = async { drain.as_mut().expect("guarded").await }, if drain.is_some() => {
                    drain = None;
                }
                message = buf_receiver.recv(),
                    if open && tcp.buffered() < config.send_buffer_bytes =>
                {
                    match message {
                        None => open = false,
                        Some(message) => {
                            let end = tcp.write(size(&message) + LENGTH_FRAME);
                            messages.push_back((end, message));
                        }
                    }
                }
                else => return,
            }
        }
    });
    (buf_sender, receiver)
}

#[cfg(test)]
mod tests {
    use std::{sync::Arc, time::Duration};

    use dag::context::Ctx;
    use rand::{SeedableRng, rngs::StdRng};

    use super::{Receiver, Sender, TcpConfig};
    use crate::{
        context::SimulatorContext,
        executor::SimulatorExecutor,
        latency::LinkLatency,
        loss::{LinkLoss, Loss, LossConfig},
        uplink::Uplink,
    };

    const MSS: u64 = 1000;

    fn ms(x: u64) -> Duration {
        Duration::from_millis(x)
    }

    fn sender() -> Sender {
        Sender::new(TcpConfig::default(), MSS)
    }

    fn send_all(tcp: &mut Sender, now: Duration) -> Vec<u64> {
        std::iter::from_fn(|| tcp.transmit(now).map(|t| t.seq)).collect()
    }

    #[test]
    fn slow_start_doubles_the_window_each_round_trip() {
        let mut tcp = sender();
        tcp.write(100 * MSS);
        assert_eq!(send_all(&mut tcp, ms(0)), (0..10).collect::<Vec<_>>());
        tcp.on_ack(ms(100), 10, &[]);
        assert_eq!(send_all(&mut tcp, ms(100)).len(), 20);
        tcp.on_ack(ms(200), 30, &[]);
        assert_eq!(send_all(&mut tcp, ms(200)).len(), 40);
    }

    #[test]
    fn a_hole_with_three_later_deliveries_is_lost_and_sent_first() {
        let mut tcp = sender();
        tcp.write(10 * MSS);
        send_all(&mut tcp, ms(0));
        tcp.on_ack(ms(100), 0, &[1, 2, 3, 4]);
        // Segment 0 is lost; the window is cut to 0.7 of 10 and the hole goes first.
        assert_eq!(tcp.cwnd, 7.0);
        assert_eq!(tcp.transmit(ms(100)).map(|t| t.seq), Some(0));
        tcp.on_ack(ms(200), 10, &[]);
        assert!(tcp.idle());
    }

    #[test]
    fn a_lost_single_segment_waits_for_the_probe() {
        let mut tcp = sender();
        tcp.write(MSS);
        send_all(&mut tcp, ms(0));
        tcp.on_ack(ms(100), 1, &[]);
        assert!(tcp.idle());
        // One segment out, and lost: the probe would wait 2 SRTT plus the minimum timeout,
        // 400 ms, but the retransmission timeout (SRTT + 200 ms) comes first.
        tcp.write(MSS);
        send_all(&mut tcp, ms(1000));
        assert_eq!(tcp.deadline(), Some(ms(1300)));
        tcp.on_deadline(ms(1300));
        assert_eq!(tcp.transmit(ms(1300)).map(|t| t.seq), Some(1));
    }

    #[test]
    fn timeouts_back_off() {
        let mut tcp = sender();
        tcp.write(MSS);
        send_all(&mut tcp, ms(0));
        // No RTT sample: the initial timeout of 1 s, then 2 s, then 4 s.
        assert_eq!(tcp.deadline(), Some(ms(1000)));
        tcp.on_deadline(ms(1000));
        assert_eq!(tcp.transmit(ms(1000)).map(|t| t.seq), Some(0));
        assert_eq!(tcp.deadline(), Some(ms(3000)));
        tcp.on_deadline(ms(3000));
        tcp.transmit(ms(3000));
        assert_eq!(tcp.deadline(), Some(ms(7000)));
        assert_eq!(tcp.cwnd, 1.0);
    }

    #[test]
    fn an_idle_connection_restarts_from_the_initial_window() {
        let mut tcp = sender();
        tcp.write(200 * MSS);
        let mut now = ms(0);
        while !tcp.idle() {
            let sent = send_all(&mut tcp, now);
            now += ms(100);
            let cum = sent.last().map_or(0, |s| s + 1);
            tcp.on_ack(now, cum, &[]);
        }
        assert!(tcp.cwnd > 100.0);
        tcp.write(200 * MSS);
        assert_eq!(send_all(&mut tcp, now + ms(10_000)).len(), 10);
    }

    #[test]
    fn the_receiver_delivers_in_order() {
        let mut receiver = Receiver::default();
        assert_eq!(receiver.receive(1, 20), 0);
        assert_eq!(receiver.delivered(), 0);
        assert_eq!(receiver.receive(0, 10), 2);
        assert_eq!(receiver.delivered(), 20);
        assert_eq!(receiver.receive(0, 10), 2);
    }

    fn run(test: impl std::future::Future<Output = ()> + Send + 'static) {
        SimulatorExecutor::run(StdRng::seed_from_u64(0), test);
    }

    fn constant(latency: Duration) -> LinkLatency {
        LinkLatency::new(latency, Duration::ZERO..Duration::ZERO)
    }

    #[test]
    fn a_large_message_takes_the_round_trips_of_slow_start() {
        run(async {
            let unlimited = || Arc::new(Uplink::new(None));
            let (sender, mut receiver) = super::channel(
                TcpConfig::default(),
                constant(ms(50)),
                unlimited(),
                unlimited(),
                None,
                |_: &u64| 100_000,
            );
            sender.send(0u64).await.unwrap();
            receiver.recv().await.unwrap();
            // 73 segments of 1376 B: windows of 10, 20 and 40, then the last 3: three round
            // trips and the last one-way trip.
            let elapsed = SimulatorContext::time();
            assert!(elapsed.abs_diff(ms(350)) < ms(1), "{elapsed:?}");
        });
    }

    fn lossy_channel(
        loss: f64,
        latency: Duration,
        size: fn(&u64) -> u64,
    ) -> (
        tokio::sync::mpsc::Sender<u64>,
        tokio::sync::mpsc::Receiver<u64>,
    ) {
        let unlimited = || Arc::new(Uplink::new(None));
        let loss = LinkLoss {
            loss: Arc::new(Loss::new(LossConfig::new(loss), 2)),
            from: 0,
            to: 1,
        };
        super::channel(
            TcpConfig::default(),
            constant(latency),
            unlimited(),
            unlimited(),
            Some(loss),
            size,
        )
    }

    #[test]
    fn a_lossy_link_delivers_everything_in_order() {
        run(async {
            let (sender, mut receiver) = lossy_channel(0.01, ms(5), |_| 5_000);
            SimulatorContext::spawn(async move {
                for message in 0..300u64 {
                    sender.send(message).await.unwrap();
                    SimulatorContext::sleep(ms(5)).await;
                }
            });
            for expected in 0..300u64 {
                assert_eq!(receiver.recv().await, Some(expected));
            }
            assert_eq!(receiver.recv().await, None);
            // 1.5 s of sending, well within what the window allows at 1% loss and a 10 ms RTT;
            // retransmissions delay messages without losing any.
            let elapsed = SimulatorContext::time();
            assert!(elapsed < Duration::from_secs(2), "{elapsed:?}");
        });
    }

    #[test]
    fn throughput_under_loss_is_near_the_mathis_bound() {
        run(async {
            // A saturated sender at 10% loss and a 40 ms RTT: the Mathis estimate is
            // 1.22 / (RTT sqrt(p)), about 96 segments per second, less with timeouts.
            let (sender, mut receiver) = lossy_channel(0.1, ms(20), |_| 100_000);
            SimulatorContext::spawn(async move {
                for message in 0..20u64 {
                    sender.send(message).await.unwrap();
                }
            });
            for _ in 0..20 {
                receiver.recv().await.unwrap();
            }
            let segments = (20 * 100_004u64).div_ceil(1376) as f64;
            let rate = segments / SimulatorContext::time().as_secs_f64();
            assert!((40.0..150.0).contains(&rate), "{rate} segments per second");
        });
    }
}
