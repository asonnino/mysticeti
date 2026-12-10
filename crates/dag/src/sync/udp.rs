// Copyright (c) Mysten Labs, Inc.
// SPDX-License-Identifier: Apache-2.0

//! The UDP transport of blocks, fragments and coded symbols: each fragment of a block, and each
//! symbol, travels as one datagram, paced to the replica's rate over all its peers. A datagram
//! received is delivered into the sender's connection like a message read from TCP, so a block
//! arrives as the fragments of it not lost.

use std::{
    net::SocketAddr,
    sync::{Arc, Mutex},
    time::Duration,
};

use bincode::Options;
use rand::Rng;
use socket2::{Domain, Protocol, Socket, Type};
use tokio::{net::UdpSocket, sync::mpsc, time::Instant};

use crate::{
    config::UdpParameters,
    metrics::Metrics,
    sync::{fragments, network::NetworkMessage},
};

/// The largest datagram read; a datagram is one packet, so far smaller.
const MAX_DATAGRAM: usize = 65_507;

/// The queue a replica sends ahead of its rate without waiting.
const BURST: Duration = Duration::from_millis(2);

/// One replica's UDP socket, the peers' addresses and the connections datagrams go into.
pub struct Datagrams {
    socket: UdpSocket,
    me: u16,
    peers: Vec<SocketAddr>,
    params: UdpParameters,
    /// When the uplink is next free, over all peers.
    free_at: Mutex<Instant>,
    /// The current connection of each peer, which its datagrams go into.
    inboxes: Mutex<Vec<Option<mpsc::Sender<NetworkMessage>>>>,
    metrics: Arc<Metrics>,
}

impl Datagrams {
    /// Bind the socket of replica `me` at `local`, with the buffers of `params`.
    pub fn bind(
        local: SocketAddr,
        me: usize,
        peers: Vec<SocketAddr>,
        params: UdpParameters,
        metrics: Arc<Metrics>,
    ) -> std::io::Result<Arc<Self>> {
        let socket = Socket::new(Domain::for_address(local), Type::DGRAM, Some(Protocol::UDP))?;
        socket.set_send_buffer_size(params.buffer_bytes)?;
        socket.set_recv_buffer_size(params.buffer_bytes)?;
        socket.set_nonblocking(true)?;
        socket.bind(&local.into())?;
        let n = peers.len();
        Ok(Arc::new(Self {
            socket: UdpSocket::from_std(socket.into())?,
            me: me as u16,
            peers,
            params,
            free_at: Mutex::new(Instant::now()),
            inboxes: Mutex::new(vec![None; n]),
            metrics,
        }))
    }

    /// Whether `message` travels over UDP.
    pub fn carries(message: &NetworkMessage) -> bool {
        matches!(
            message,
            NetworkMessage::Block(..) | NetworkMessage::Fragments(..) | NetworkMessage::Symbols(..)
        )
    }

    /// Deliver the datagrams of `peer` into `inbox` from now on.
    pub fn connect(&self, peer: usize, inbox: mpsc::Sender<NetworkMessage>) {
        self.inboxes.lock().unwrap()[peer] = Some(inbox);
    }

    /// Send `message` to `peer`, one datagram per fragment or symbol.
    pub async fn send(&self, peer: usize, message: NetworkMessage) {
        for packet in packets(message) {
            let mut datagram = self.me.to_le_bytes().to_vec();
            wire()
                .serialize_into(&mut datagram, &packet)
                .expect("Serialization should not fail");
            self.pace(datagram.len()).await;
            match self.socket.send_to(&datagram, self.peers[peer]).await {
                Ok(_) => self.metrics.inc_udp_packets("sent"),
                Err(err) => {
                    tracing::debug!("UDP send to {peer} failed: {err}");
                    self.metrics.inc_udp_packets("failed");
                }
            }
        }
    }

    /// Wait until the uplink, at the configured rate, has room for `bytes` more. A packet goes at
    /// once while the queue ahead of it is shorter than [`BURST`]: timers have a resolution of a
    /// millisecond, far longer than a packet takes.
    async fn pace(&self, bytes: usize) {
        let transmission =
            Duration::from_secs_f64(bytes as f64 * 8.0 / (self.params.rate_mbps * 1e6));
        let now = Instant::now();
        let start = {
            let mut free_at = self.free_at.lock().unwrap();
            let start = (*free_at).max(now);
            *free_at = start + transmission;
            start
        };
        if start > now + BURST {
            tokio::time::sleep_until(start - BURST).await;
        }
    }

    /// Read datagrams and deliver each into its sender's connection, until the socket fails.
    pub async fn receive(self: Arc<Self>) {
        let mut buffer = vec![0u8; MAX_DATAGRAM];
        loop {
            let len = match self.socket.recv_from(&mut buffer).await {
                Ok((len, _)) => len,
                Err(err) => {
                    tracing::warn!("UDP receive failed: {err}");
                    return;
                }
            };
            let Some((from, message)) = decode(&buffer[..len]) else {
                tracing::warn!("Invalid datagram of {len} bytes");
                continue;
            };
            if self.params.drop > 0.0 && rand::thread_rng().gen_bool(self.params.drop) {
                self.metrics.inc_udp_packets("dropped");
                continue;
            }
            self.metrics.inc_udp_packets("received");
            let inbox = self.inboxes.lock().unwrap().get(from).cloned().flatten();
            let delivered = match inbox {
                Some(inbox) => inbox.send(message).await.is_ok(),
                None => false,
            };
            if !delivered {
                tracing::debug!("UDP: no connection from {from} for a datagram");
                self.metrics.inc_udp_packets("unrouted");
            }
        }
    }
}

/// The sender and the message of a datagram, if it is one this transport sent.
fn decode(datagram: &[u8]) -> Option<(usize, NetworkMessage)> {
    let (from, body) = datagram.split_first_chunk::<2>()?;
    let message = wire().deserialize::<NetworkMessage>(body).ok()?;
    Datagrams::carries(&message).then_some((u16::from_le_bytes(*from) as usize, message))
}

/// The encoding of datagrams: as on TCP, but lengths and integers as varints.
fn wire() -> impl Options {
    bincode::DefaultOptions::new().with_varint_encoding()
}

/// The packets of `message`: one per fragment of a block, per fragment, or per symbol.
fn packets(message: NetworkMessage) -> Vec<NetworkMessage> {
    match message {
        NetworkMessage::Block(block, stamp) => fragments::split(&block, |_| true)
            .into_iter()
            .map(|f| NetworkMessage::Fragments(vec![f], stamp))
            .collect(),
        NetworkMessage::Fragments(parts, stamp) => parts
            .into_iter()
            .map(|f| NetworkMessage::Fragments(vec![f], stamp))
            .collect(),
        NetworkMessage::Symbols(symbols, stamp) => symbols
            .into_iter()
            .map(|s| NetworkMessage::Symbols(vec![s], stamp))
            .collect(),
        other => vec![other],
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        block::RoundNumber,
        sync::{
            coding::{cover, encode},
            loss::Report,
            network::Stamp,
        },
        test_util::sized_block,
    };

    /// The UDP payload of one Ethernet frame of 1500 bytes.
    const ETHERNET_PAYLOAD: usize = 1500 - 20 - 8;

    fn stamp() -> Stamp {
        Stamp {
            at: Duration::from_secs(1_000_000),
            report: Some(Report::new(0.01, 0.5)),
        }
    }

    fn datagram_bytes(message: &NetworkMessage) -> usize {
        2 + wire().serialized_size(message).unwrap() as usize
    }

    #[test]
    fn every_packet_fits_one_ethernet_frame() {
        let block = sized_block(1, 5, 40_000);
        let parts = packets(NetworkMessage::Block(block.clone(), stamp()));
        assert_eq!(
            parts.len(),
            fragments::count(block.serialized_bytes().len()) as usize
        );
        for part in &parts {
            assert!(
                datagram_bytes(part) <= ETHERNET_PAYLOAD,
                "{}",
                datagram_bytes(part)
            );
        }
        for n in [10, 50, 100] {
            let top: RoundNumber = 6;
            let blocks: Vec<_> = (2..=top)
                .flat_map(|r| {
                    (0..n as u64)
                        .map(move |a| sized_block(a, r, 500 + (a * r * 1_337) as usize % 9_000))
                })
                .collect();
            let (covered, slots, counts) = cover(&blocks, top, top - 1, n);
            let symbols = encode(&Arc::new(covered), &slots, &counts, top, [7, 8], true);
            for symbol in packets(NetworkMessage::Symbols(symbols, stamp())) {
                assert!(
                    datagram_bytes(&symbol) <= ETHERNET_PAYLOAD,
                    "n = {n}: {}",
                    datagram_bytes(&symbol)
                );
            }
        }
    }

    #[tokio::test]
    async fn a_block_arrives_over_udp_as_its_fragments() {
        let metrics = Metrics::new_for_test(2);
        let local: SocketAddr = "127.0.0.1:0".parse().unwrap();
        let params = UdpParameters::default();
        let a = Datagrams::bind(local, 0, vec![local; 2], params.clone(), metrics.clone()).unwrap();
        let b = Datagrams::bind(local, 1, vec![local; 2], params, metrics).unwrap();
        let addresses = vec![
            a.socket.local_addr().unwrap(),
            b.socket.local_addr().unwrap(),
        ];
        let a = Arc::new(Datagrams {
            peers: addresses,
            ..Arc::into_inner(a).unwrap()
        });
        let (inbox, mut received) = mpsc::channel(64);
        b.connect(0, inbox);
        tokio::spawn(b.clone().receive());
        let block = sized_block(0, 3, 10_000);
        a.send(1, NetworkMessage::Block(block.clone(), stamp()))
            .await;
        let mut indices = Vec::new();
        while indices.len() < fragments::count(block.serialized_bytes().len()) as usize {
            match received.recv().await.unwrap() {
                NetworkMessage::Fragments(parts, sent) => {
                    assert_eq!(sent, stamp());
                    assert_eq!(parts[0].reference, *block.reference());
                    indices.push(parts[0].index);
                }
                other => panic!("unexpected {other:?}"),
            }
        }
        indices.sort();
        assert_eq!(indices, (0..indices.len() as u16).collect::<Vec<_>>());
    }
}
