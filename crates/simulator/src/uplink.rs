// Copyright (c) Mysten Labs, Inc.
// SPDX-License-Identifier: Apache-2.0

//! A node's uplink and downlink: every message it sends, to any peer, leaves through one queue
//! at a fixed rate, and every message it receives, from any peer, arrives through another; each
//! is cut into packets that each pay a framing overhead.

use std::{sync::Mutex, time::Duration};

use serde::{Deserialize, Serialize};

/// Bytes of the length frame in front of each message on the wire.
const LENGTH_FRAME: u64 = 4;

/// A downlink has the fields of an uplink; its buffer is the bytes it queues before it drops
/// datagrams (lossy links) or delays them (reliable links never drop).
pub type DownlinkConfig = UplinkConfig;

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct UplinkConfig {
    /// Transmission rate of every node's uplink, in Mb/s.
    pub rate_mbps: f64,
    /// Bytes an uplink queues before a link stops taking messages (the sender then waits);
    /// unbounded when unset.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub buffer_bytes: Option<u64>,
    /// Largest payload of one packet, in bytes.
    #[serde(default = "defaults::packet_payload")]
    pub packet_payload: u64,
    /// Framing each packet pays (IP, UDP and encryption headers), in bytes.
    #[serde(default = "defaults::packet_overhead")]
    pub packet_overhead: u64,
}

mod defaults {
    pub fn packet_payload() -> u64 {
        1380
    }

    pub fn packet_overhead() -> u64 {
        80
    }
}

impl UplinkConfig {
    pub fn new(rate_mbps: f64) -> Self {
        Self {
            rate_mbps,
            buffer_bytes: None,
            packet_payload: defaults::packet_payload(),
            packet_overhead: defaults::packet_overhead(),
        }
    }

    pub fn validate(&self) -> Result<(), String> {
        if !(self.rate_mbps.is_finite() && self.rate_mbps > 0.0) {
            return Err(format!("invalid uplink rate of {} Mb/s", self.rate_mbps));
        }
        if self.packet_payload == 0 {
            return Err("packets must carry a payload".to_string());
        }
        Ok(())
    }

    /// Bytes on the wire for a message encoded in `message_bytes`: the message and its length
    /// frame, cut into packets of at most `packet_payload` bytes, each with its overhead.
    pub fn wire_bytes(&self, message_bytes: u64) -> u64 {
        let framed = message_bytes + LENGTH_FRAME;
        framed + framed.div_ceil(self.packet_payload) * self.packet_overhead
    }

    fn time_for(&self, bytes: u64) -> Duration {
        Duration::from_secs_f64(bytes as f64 * 8.0 / (self.rate_mbps * 1e6))
    }
}

/// The queue of one node's uplink. Without a config it has no rate: messages leave at once.
pub struct Uplink {
    config: Option<UplinkConfig>,
    /// When the last message queued has left.
    free_at: Mutex<Duration>,
}

impl Uplink {
    pub fn new(config: Option<UplinkConfig>) -> Self {
        Self {
            config,
            free_at: Mutex::new(Duration::ZERO),
        }
    }

    /// Queue a message encoded in `message_bytes` at time `now`; the time its last packet
    /// leaves.
    pub fn send(&self, now: Duration, message_bytes: u64) -> Duration {
        let Some(config) = &self.config else {
            return now;
        };
        let mut free_at = self.free_at.lock().expect("uplink poisoned");
        let start = (*free_at).max(now);
        *free_at = start + config.time_for(config.wire_bytes(message_bytes));
        *free_at
    }

    /// The packets a message encoded in `message_bytes` takes; with no config, the default
    /// packet payload.
    pub fn packets(&self, message_bytes: u64) -> u64 {
        let payload = self
            .config
            .as_ref()
            .map_or(defaults::packet_payload(), |config| config.packet_payload);
        (message_bytes + LENGTH_FRAME).div_ceil(payload)
    }

    /// The largest payload of one packet.
    pub fn packet_payload(&self) -> u64 {
        self.config
            .as_ref()
            .map_or(defaults::packet_payload(), |config| config.packet_payload)
    }

    /// A message encoded in `message_bytes` reaches this downlink at `now`; the time its last
    /// packet has been received. With `drop_when_full`, a message that finds the buffer full is
    /// dropped (`None`).
    pub fn receive(
        &self,
        now: Duration,
        message_bytes: u64,
        drop_when_full: bool,
    ) -> Option<Duration> {
        if drop_when_full && !self.wait(now).is_zero() {
            return None;
        }
        Some(self.send(now, message_bytes))
    }

    /// How long a sender must wait at `now` before the queue has room for another message:
    /// zero when it has room, or when the buffer is unbounded.
    pub fn wait(&self, now: Duration) -> Duration {
        let Some(config) = &self.config else {
            return Duration::ZERO;
        };
        let Some(buffer) = config.buffer_bytes else {
            return Duration::ZERO;
        };
        let backlog = self
            .free_at
            .lock()
            .expect("uplink poisoned")
            .saturating_sub(now);
        backlog.saturating_sub(config.time_for(buffer))
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::{Uplink, UplinkConfig};

    fn ms(x: f64) -> Duration {
        Duration::from_secs_f64(x / 1e3)
    }

    #[test]
    fn wire_bytes_add_a_frame_and_one_overhead_per_packet() {
        let config = UplinkConfig::new(1.0);
        assert_eq!(config.wire_bytes(0), 4 + 80);
        assert_eq!(config.wire_bytes(1376), 1380 + 80);
        assert_eq!(config.wire_bytes(1377), 1381 + 2 * 80);
        assert_eq!(config.wire_bytes(10_000), 10_004 + 8 * 80);
    }

    #[test]
    fn without_a_rate_messages_leave_at_once() {
        let uplink = Uplink::new(None);
        assert_eq!(uplink.send(ms(5.0), 1_000_000), ms(5.0));
        assert_eq!(uplink.wait(ms(5.0)), Duration::ZERO);
    }

    #[test]
    fn messages_queue_one_after_another() {
        // 8 Mb/s: one byte per microsecond.
        let config = UplinkConfig::new(8.0);
        let uplink = Uplink::new(Some(config.clone()));
        let first = config.wire_bytes(10_000) as f64 / 1e3;
        let departure = uplink.send(ms(0.0), 10_000);
        assert!((departure.as_secs_f64() * 1e3 - first).abs() < 1e-6);
        // Sent while the first is still leaving, the second starts when the first has left.
        let second = uplink.send(ms(1.0), 10_000);
        assert!((second.as_secs_f64() * 1e3 - 2.0 * first).abs() < 1e-6);
        // Sent after the queue drained, a message starts at once.
        let later = uplink.send(ms(100.0), 0);
        assert!((later.as_secs_f64() * 1e3 - (100.0 + 84.0 / 1e3)).abs() < 1e-6);
    }

    #[test]
    fn a_full_buffer_makes_senders_wait() {
        let config = UplinkConfig {
            buffer_bytes: Some(20_000),
            ..UplinkConfig::new(8.0)
        };
        let uplink = Uplink::new(Some(config.clone()));
        assert_eq!(uplink.wait(ms(0.0)), Duration::ZERO);
        // 30 KB queued against a 20 KB buffer: the sender waits until 10 KB have left.
        uplink.send(ms(0.0), 30_000);
        let backlog = config.wire_bytes(30_000) as f64 / 1e3;
        let wait = uplink.wait(ms(0.0)).as_secs_f64() * 1e3;
        assert!((wait - (backlog - 20.0)).abs() < 1e-6, "wait {wait} ms");
        assert_eq!(uplink.wait(ms(backlog - 20.0)), Duration::ZERO);
    }

    #[test]
    fn a_full_downlink_drops_datagrams_and_delays_reliable_messages() {
        let config = UplinkConfig {
            buffer_bytes: Some(20_000),
            ..UplinkConfig::new(8.0)
        };
        let downlink = Uplink::new(Some(config.clone()));
        let first = downlink
            .receive(ms(0.0), 30_000, true)
            .expect("an empty buffer takes it");
        assert!(downlink.receive(ms(0.0), 1_000, true).is_none());
        let reliable = downlink.receive(ms(0.0), 1_000, false).expect("reliable");
        assert!(reliable > first);
    }

    #[test]
    fn invalid_rates_are_rejected() {
        assert!(UplinkConfig::new(0.0).validate().is_err());
        assert!(UplinkConfig::new(f64::NAN).validate().is_err());
        assert!(UplinkConfig::new(100.0).validate().is_ok());
    }
}
