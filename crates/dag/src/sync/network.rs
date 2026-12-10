// Copyright (c) Mysten Labs, Inc.
// SPDX-License-Identifier: Apache-2.0

use std::{collections::HashMap, io, net::SocketAddr, ops::Range, sync::Arc, time::Duration};

use futures::{
    FutureExt,
    future::{Either, select, select_all},
};
use rand::{Rng, prelude::ThreadRng};
use serde::{Deserialize, Serialize};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{
        TcpListener, TcpSocket, TcpStream,
        tcp::{OwnedReadHalf, OwnedWriteHalf},
    },
    runtime::Handle,
    select,
    sync::mpsc,
    time::Instant,
};

use crate::{
    authority::Authority,
    block::{Block, BlockReference, RoundNumber},
    config::UdpParameters,
    data::Data,
    metrics::{Metrics, print_network_address_table},
    sync::{coding::Symbol, fragments::Fragment, loss::Report, udp::Datagrams},
};

const PING_INTERVAL: Duration = Duration::from_secs(30);

/// The longest wait for a connection, or for the peer's handshake on it, before trying again.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(1);

/// The peer's handshake, or an error if it does not come within [`CONNECT_TIMEOUT`].
async fn read_handshake(stream: &mut TcpStream) -> io::Result<u64> {
    tokio::time::timeout(CONNECT_TIMEOUT, stream.read_u64())
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "no handshake"))?
}

/// When a message was sent, by its sender's clock (see [`super::queueing`]), and, with adaptive
/// coding, the sender's loss report ([`Report`]).
#[derive(Debug, Serialize, Deserialize, Clone, Copy, Default, PartialEq, Eq)]
pub struct Stamp {
    pub at: Duration,
    pub report: Option<Report>,
}

#[derive(Debug, Serialize, Deserialize)]
pub enum NetworkMessage {
    SubscribeOwnFrom(RoundNumber), // subscribe from round number excluding
    /// A block, with its sender's stamp.
    Block(Data<Block>, Stamp),
    /// Request a few specific block references (this is not indented for large requests).
    RequestBlocks(Vec<BlockReference>),
    /// Indicate that a requested block is not found.
    BlockNotFound(Vec<BlockReference>),
    /// Request the receiver's own blocks above the first round up to the second, beside its
    /// live stream: the history a subscriber skipped to catch up first (K-partial designs).
    RequestOwnRange(RoundNumber, RoundNumber),
    /// Request the blocks one round above each of a few claimed leader blocks that reference it
    /// (its votes), which back a claim for it (K-partial sparse design).
    RequestVotes(Vec<BlockReference>),
    /// Fragments of one block, with their sender's stamp: the part of a block
    /// that arrived over a datagram transport, or the fragments a request asked for.
    Fragments(Vec<Fragment>, Stamp),
    /// Request the fragments of a block held in part that the requester lacks.
    RequestFragments(BlockReference, Vec<u16>),
    /// Request the blocks at slots `(author, round)` of the window of a block, by its window
    /// bitmap, that the requester lacks.
    RequestWindow(BlockReference, Vec<(Authority, RoundNumber)>),
    /// Coded symbols over the fragments of recent rounds, with their sender's stamp; one packet
    /// each over a datagram transport.
    Symbols(Vec<Symbol>, Stamp),
}

pub struct Network {
    connection_receiver: mpsc::Receiver<Connection>,
}

pub struct Connection {
    pub peer_id: usize,
    pub sender: mpsc::Sender<NetworkMessage>,
    pub receiver: mpsc::Receiver<NetworkMessage>,
}

impl Network {
    #[cfg(any(test, feature = "simulator"))]
    pub fn new_from_raw(connection_receiver: mpsc::Receiver<Connection>) -> Self {
        Self {
            connection_receiver,
        }
    }

    pub async fn load(
        addresses: &[SocketAddr],
        our_id: Authority,
        local_addr: SocketAddr,
        metrics: Arc<Metrics>,
        udp: Option<UdpParameters>,
    ) -> Self {
        print_network_address_table(addresses);
        Self::from_socket_addresses(addresses, our_id.index(), local_addr, metrics, udp).await
    }

    pub fn connection_receiver(&mut self) -> &mut mpsc::Receiver<Connection> {
        &mut self.connection_receiver
    }

    pub async fn from_socket_addresses(
        addresses: &[SocketAddr],
        our_id: usize,
        local_addr: SocketAddr,
        metrics: Arc<Metrics>,
        udp: Option<UdpParameters>,
    ) -> Self {
        if our_id >= addresses.len() {
            panic!(
                "our_id {our_id} is larger then address length {}",
                addresses.len()
            );
        }
        let server = TcpListener::bind(local_addr)
            .await
            .expect("Failed to bind to local socket");
        let mut worker_senders: HashMap<usize, mpsc::UnboundedSender<TcpStream>> =
            HashMap::default();
        let handle = Handle::current();
        let datagrams = udp.map(|params| {
            let datagrams = Datagrams::bind(
                local_addr,
                our_id,
                addresses.to_vec(),
                params,
                metrics.clone(),
            )
            .expect("Failed to bind UDP socket");
            handle.spawn(datagrams.clone().receive());
            datagrams
        });
        let (connection_sender, connection_receiver) = mpsc::channel(16);
        for (id, address) in addresses.iter().enumerate() {
            if id == our_id {
                continue;
            }
            let (sender, receiver) = mpsc::unbounded_channel();
            assert!(
                addresses.iter().filter(|a| *a == address).count() == 1,
                "Duplicated address {} in list",
                address
            );
            worker_senders.insert(id, sender);
            handle.spawn(
                Worker {
                    peer: *address,
                    peer_id: id,
                    our_id,
                    connection_sender: connection_sender.clone(),
                    active_immediately: id < our_id,
                    metrics: metrics.clone(),
                    datagrams: datagrams.clone(),
                }
                .run(receiver),
            );
        }
        handle.spawn(
            Server {
                server,
                worker_senders: Arc::new(worker_senders),
            }
            .run(),
        );
        Self {
            connection_receiver,
        }
    }
}

struct Server {
    server: TcpListener,
    worker_senders: Arc<HashMap<usize, mpsc::UnboundedSender<TcpStream>>>,
}

impl Server {
    /// Accept connections, and hand each to the worker of the peer its handshake names.
    async fn run(self) {
        loop {
            let (mut socket, remote) = self.server.accept().await.expect("Accept failed");
            let worker_senders = self.worker_senders.clone();
            tokio::spawn(async move {
                let peer = match read_handshake(&mut socket).await {
                    Ok(handshake) if handshake & !Worker::PEER_MASK == Worker::ACTIVE_HANDSHAKE => {
                        (handshake & Worker::PEER_MASK) as usize
                    }
                    _ => {
                        tracing::warn!("Dropping a connection from {remote} without a handshake");
                        return;
                    }
                };
                match worker_senders.get(&peer) {
                    Some(sender) => {
                        sender.send(socket).ok();
                    }
                    None => tracing::warn!("Dropping a connection from unknown peer {peer}"),
                }
            });
        }
    }
}

struct Worker {
    peer: SocketAddr,
    peer_id: usize,
    our_id: usize,
    connection_sender: mpsc::Sender<Connection>,
    active_immediately: bool,
    metrics: Arc<Metrics>,
    datagrams: Option<Arc<Datagrams>>,
}

struct WorkerConnection {
    sender: mpsc::Sender<NetworkMessage>,
    receiver: mpsc::Receiver<NetworkMessage>,
    peer_id: usize,
    metrics: Arc<Metrics>,
    datagrams: Option<Arc<Datagrams>>,
}

impl Worker {
    /// The connecting side's handshake, with its authority index in the low bits.
    const ACTIVE_HANDSHAKE: u64 = 0xFEFE0000;
    const PEER_MASK: u64 = 0xFFFF;
    const PASSIVE_HANDSHAKE: u64 = 0x0000AEAE;
    const MAX_SIZE: u32 = 16 * 1024 * 1024;

    #[tracing::instrument(
        level = "debug",
        skip_all,
        fields(peer = %Authority::from(self.peer_id))
    )]
    async fn run(self, mut receiver: mpsc::UnboundedReceiver<TcpStream>) -> Option<()> {
        let initial_delay = if self.active_immediately {
            Duration::ZERO
        } else {
            sample_delay(Duration::from_secs(1)..Duration::from_secs(5))
        };
        let mut work = self.connect_and_handle(initial_delay, self.peer).boxed();
        loop {
            match select(work, receiver.recv().boxed()).await {
                Either::Left((_work, _receiver)) => {
                    let delay = sample_delay(Duration::from_secs(1)..Duration::from_secs(5));
                    work = self.connect_and_handle(delay, self.peer).boxed();
                }
                Either::Right((received, _work)) => {
                    // A closed channel means the server is terminated
                    let received = received?;
                    tracing::debug!("Replaced connection for {}", self.peer_id);
                    work = self.handle_passive_stream(received).boxed();
                }
            }
        }
    }

    #[tracing::instrument(
        level = "debug",
        skip_all,
        fields(peer = %Authority::from(self.peer_id))
    )]
    async fn connect_and_handle(&self, delay: Duration, peer: SocketAddr) -> io::Result<()> {
        // this is critical to avoid race between active and passive connections
        tokio::time::sleep(delay).await;
        let mut stream = loop {
            let socket = if peer.is_ipv4() {
                TcpSocket::new_v4().unwrap()
            } else {
                TcpSocket::new_v6().unwrap()
            };
            // A connect whose SYN was dropped waits out the kernel's retransmissions, over ten
            // seconds; a new attempt is quicker.
            match tokio::time::timeout(CONNECT_TIMEOUT, socket.connect(peer)).await {
                Ok(Ok(stream)) => break stream,
                Ok(Err(err)) => {
                    tracing::debug!("Connect to {peer} failed: {err}");
                    tokio::time::sleep(Duration::from_secs(1)).await
                }
                Err(_) => tracing::debug!("Connect to {peer} timed out"),
            }
        };
        stream.set_nodelay(true)?;
        stream
            .write_u64(Self::ACTIVE_HANDSHAKE | self.our_id as u64)
            .await?;
        let handshake = read_handshake(&mut stream).await?;
        if handshake != Self::PASSIVE_HANDSHAKE {
            tracing::warn!("Invalid passive handshake: {handshake}");
            return Ok(());
        }
        let Some(connection) = self.make_connection().await else {
            // todo - pass signal to break the main loop
            return Ok(());
        };
        Self::handle_stream(stream, connection).await
    }

    #[tracing::instrument(
        level = "debug",
        skip_all,
        fields(peer = %Authority::from(self.peer_id))
    )]
    async fn handle_passive_stream(&self, mut stream: TcpStream) -> io::Result<()> {
        stream.set_nodelay(true)?;
        // The server has read the active handshake, to know the peer.
        stream.write_u64(Self::PASSIVE_HANDSHAKE).await?;
        let Some(connection) = self.make_connection().await else {
            // todo - pass signal to break the main loop
            return Ok(());
        };
        Self::handle_stream(stream, connection).await
    }

    #[tracing::instrument(
        level = "debug",
        skip_all,
        fields(peer = %Authority::from(connection.peer_id))
    )]
    async fn handle_stream(stream: TcpStream, connection: WorkerConnection) -> io::Result<()> {
        let WorkerConnection {
            sender,
            receiver,
            peer_id,
            metrics,
            datagrams,
        } = connection;
        tracing::debug!("Connected to {}", peer_id);
        let (reader, writer) = stream.into_split();
        let (pong_sender, pong_receiver) = mpsc::channel(16);
        let write_fut =
            Self::handle_write_stream(writer, receiver, pong_receiver, metrics, peer_id, datagrams)
                .boxed();
        let read_fut = Self::handle_read_stream(reader, sender, pong_sender).boxed();
        let (r, _, _) = select_all([write_fut, read_fut]).await;
        tracing::debug!("Disconnected from {}", peer_id);
        r
    }

    async fn handle_write_stream(
        mut writer: OwnedWriteHalf,
        mut receiver: mpsc::Receiver<NetworkMessage>,
        mut pong_receiver: mpsc::Receiver<i64>,
        metrics: Arc<Metrics>,
        peer_id: usize,
        datagrams: Option<Arc<Datagrams>>,
    ) -> io::Result<()> {
        let start = Instant::now();
        let mut ping_deadline = start + PING_INTERVAL;
        loop {
            select! {
                _deadline = tokio::time::sleep_until(ping_deadline) => {
                    ping_deadline += PING_INTERVAL;
                    let ping_time = start.elapsed().as_micros() as i64;
                    // because we wait for PING_INTERVAL the interval it can't be 0
                    assert!(ping_time > 0);
                    let ping = encode_ping(ping_time);
                    writer.write_all(&ping).await?;
                }
                received = pong_receiver.recv() => {
                    // We have an embedded ping-pong protocol for measuring RTT:
                    //
                    // Every PING_INTERVAL node emits a "ping",
                    // positive number encoding some local time.
                    // On receiving positive ping, node replies
                    // with "pong" (negative number, i.e. ping.neg()).
                    // On receiving negative number we can calculate
                    // RTT by negating and getting original ping time.
                    // todo - we trust remote peer here, might want
                    // to enforce ping (not critical for safety).

                    // todo - pass signal? (pong_sender closed)
                    let Some(ping) = received else {
                        return Ok(());
                    };
                    if ping == 0 {
                        tracing::warn!("Invalid ping: {ping}");
                        return Ok(());
                    }
                    if ping > 0 {
                        match ping.checked_neg() {
                            Some(pong) => {
                                let pong = encode_ping(pong);
                                writer.write_all(&pong).await?;
                            },
                            None => {
                                tracing::warn!("Invalid ping: {ping}");
                                return Ok(());
                            }
                        }
                    } else {
                        match ping.checked_neg().and_then(|n|u64::try_from(n).ok()) {
                            Some(our_ping) => {
                                let time = start.elapsed().as_micros() as u64;
                                match time.checked_sub(our_ping) {
                                    Some(delay) => {
                                        metrics.observe_connection_latency(
                                            peer_id,
                                            Duration::from_micros(delay),
                                        );
                                    },
                                    None => {
                                        tracing::warn!(
                                            "Invalid ping: {ping}, \
                                            greater than current time {time}"
                                        );
                                        return Ok(());
                                    }
                                }

                            },
                            None => {
                                tracing::warn!("Invalid pong: {ping}");
                                return Ok(());
                            }
                        }
                    }
                }
                received = receiver.recv() => {
                    // todo - pass signal to break main loop
                    let Some(message) = received else {
                        return Ok(());
                    };
                    if let Some(datagrams) = datagrams.as_ref().filter(|_| Datagrams::carries(&message)) {
                        datagrams.send(peer_id, message).await;
                        continue;
                    }
                    let serialized = bincode::serialize(&message)
                        .expect("Serialization should not fail");
                    writer.write_u32(serialized.len() as u32).await?;
                    writer.write_all(&serialized).await?;
                }
            }
        }
    }

    async fn handle_read_stream(
        mut stream: OwnedReadHalf,
        sender: mpsc::Sender<NetworkMessage>,
        pong_sender: mpsc::Sender<i64>,
    ) -> io::Result<()> {
        // stdlib has a special fast implementation for generating n-size byte vectors,
        // see impl SpecFromElem for u8
        // Note that Box::new([0u8; Self::MAX_SIZE as usize]); does not work with large MAX_SIZE
        let mut buf = vec![0u8; Self::MAX_SIZE as usize].into_boxed_slice();
        loop {
            let size = stream.read_u32().await?;
            if size > Self::MAX_SIZE {
                tracing::warn!("Invalid size: {size}");
                return Ok(());
            }
            if size == 0 {
                // ping message
                let buf = &mut buf[..PING_SIZE - 4 /*Already read size(u32)*/];
                let read = stream.read_exact(buf).await?;
                assert_eq!(read, buf.len());
                let pong = decode_ping(buf);
                if pong_sender.send(pong).await.is_err() {
                    return Ok(()); // write stream closed
                }
                continue;
            }
            let buf = &mut buf[..size as usize];
            let read = stream.read_exact(buf).await?;
            assert_eq!(read, buf.len());
            match bincode::deserialize::<NetworkMessage>(buf) {
                Ok(message) => {
                    if sender.send(message).await.is_err() {
                        // todo - pass signal to break main loop
                        return Ok(());
                    }
                }
                Err(err) => {
                    tracing::warn!("Failed to deserialize: {}", err);
                    return Ok(());
                }
            }
        }
    }

    async fn make_connection(&self) -> Option<WorkerConnection> {
        // Datagrams come one fragment or symbol at a time, so their connection holds more.
        let capacity = if self.datagrams.is_some() { 1024 } else { 16 };
        let (network_in_sender, network_in_receiver) = mpsc::channel(capacity);
        if let Some(datagrams) = &self.datagrams {
            datagrams.connect(self.peer_id, network_in_sender.clone());
        }
        let (network_out_sender, network_out_receiver) = mpsc::channel(16);
        let connection = Connection {
            peer_id: self.peer_id,
            sender: network_out_sender,
            receiver: network_in_receiver,
        };
        self.connection_sender.send(connection).await.ok()?;
        Some(WorkerConnection {
            sender: network_in_sender,
            receiver: network_out_receiver,
            peer_id: self.peer_id,
            metrics: self.metrics.clone(),
            datagrams: self.datagrams.clone(),
        })
    }
}

fn sample_delay(range: Range<Duration>) -> Duration {
    ThreadRng::default().gen_range(range)
}

const PING_SIZE: usize = 12;
fn encode_ping(message: i64) -> [u8; PING_SIZE] {
    let mut m = [0u8; 12];
    m[4..].copy_from_slice(&message.to_le_bytes());
    m
}

fn decode_ping(message: &[u8]) -> i64 {
    let mut m = [0u8; 8];
    m.copy_from_slice(message); // asserts message.len() == 8
    i64::from_le_bytes(m)
}

#[cfg(test)]
mod test {
    use std::collections::HashSet;

    use crate::{committee::Committee, metrics::Metrics, test_util::networks_and_addresses};

    #[ignore]
    #[tokio::test]
    async fn network_connect_test() {
        let committee = Committee::new_test(vec![1, 1, 1]);
        let metrics: Vec<_> = committee
            .authorities()
            .map(|_| Metrics::new_for_test(committee.len()))
            .collect();
        let (networks, addresses) = networks_and_addresses(&metrics, 5001).await;
        for (mut network, address) in networks.into_iter().zip(addresses.iter()) {
            let mut waiting_peers: HashSet<_> = HashSet::from_iter(addresses.iter().copied());
            waiting_peers.remove(address);
            while let Some(connection) = network.connection_receiver.recv().await {
                let peer = &addresses[connection.peer_id];
                eprintln!("{address} connected to {peer}");
                waiting_peers.remove(peer);
                if waiting_peers.is_empty() {
                    break;
                }
            }
        }
    }
}
