// Copyright (c) Mysten Labs, Inc.
// SPDX-License-Identifier: Apache-2.0

use std::{
    collections::{BTreeMap, HashMap},
    fmt::Debug,
    sync::Arc,
    time::Duration,
};

use tokio::{select, sync::mpsc};

use super::context::SimulatorContext;
use super::equivocator::Equivocator;
use super::executor::Sleep;
use super::latency::{ExponentialJitter, LatencyModel, LinkLatency};
use super::loss::{LinkLoss, Loss, LossConfig};
use super::tcp::{self, TcpConfig};
use super::uplink::{DownlinkConfig, Uplink, UplinkConfig};
use consensus::leader::LeaderElection;
use dag::committee::Committee;
use dag::context::Ctx;
use dag::sync::{
    fragments,
    network::{Connection, Network, NetworkMessage, Stamp},
};

/// Most messages a link holds in flight before it stops taking new ones.
const MAX_IN_FLIGHT: usize = 1024;

/// The bytes a stamp's report adds to each packet.
fn report_bytes(stamp: &Stamp) -> u64 {
    if stamp.report.is_some() {
        dag::sync::loss::REPORT_BYTES as u64
    } else {
        0
    }
}

/// The encoded size of a message, in bytes: a block, alone or in part, as its fragments.
fn message_bytes(message: &NetworkMessage) -> u64 {
    match message {
        NetworkMessage::Block(block, stamp) => {
            let len = block.serialized_bytes().len();
            fragments::wire_bytes(len) + report_bytes(stamp) * fragments::count(len) as u64
        }
        NetworkMessage::Fragments(parts, stamp) => parts
            .iter()
            .map(|f| (fragments::FRAGMENT_HEADER + f.bytes.len()) as u64 + report_bytes(stamp))
            .sum(),
        NetworkMessage::Symbols(symbols, stamp) => symbols
            .iter()
            .map(|s| s.wire_bytes() as u64 + report_bytes(stamp))
            .sum(),
        _ => bincode::serialized_size(message).unwrap_or(0),
    }
}

/// The encoded size of a message in a byte stream: a block whole, any other message as over
/// datagrams.
fn stream_bytes(message: &NetworkMessage) -> u64 {
    match message {
        NetworkMessage::Block(block, stamp) => {
            block.serialized_bytes().len() as u64 + report_bytes(stamp)
        }
        other => message_bytes(other),
    }
}

/// How a message that carries a block travels over a datagram transport: one packet per
/// fragment, those that arrive delivered as [`NetworkMessage::Fragments`]; and coded symbols,
/// one packet each.
pub struct Split<T> {
    /// The packets of a message cut into fragments; `None` for any other message.
    pub fragments: fn(&T) -> Option<u64>,
    /// What of a message arrives, given which of its fragments are lost (not all of them).
    pub keep: fn(T, &[bool]) -> T,
}

// By hand: a derive would ask `T: Copy`.
impl<T> Clone for Split<T> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<T> Copy for Split<T> {}

fn message_fragments(message: &NetworkMessage) -> Option<u64> {
    match message {
        NetworkMessage::Block(block, _) => {
            Some(fragments::count(block.serialized_bytes().len()) as u64)
        }
        NetworkMessage::Fragments(parts, _) => Some(parts.len() as u64),
        NetworkMessage::Symbols(symbols, _) => Some(symbols.len() as u64),
        _ => None,
    }
}

fn keep_fragments(message: NetworkMessage, lost: &[bool]) -> NetworkMessage {
    match message {
        NetworkMessage::Block(block, sent_at) => {
            NetworkMessage::Fragments(fragments::split(&block, |i| !lost[i as usize]), sent_at)
        }
        NetworkMessage::Fragments(parts, sent_at) => NetworkMessage::Fragments(
            parts
                .into_iter()
                .zip(lost)
                .filter(|(_, lost)| !**lost)
                .map(|(part, _)| part)
                .collect(),
            sent_at,
        ),
        NetworkMessage::Symbols(symbols, sent_at) => NetworkMessage::Symbols(
            symbols
                .into_iter()
                .zip(lost)
                .filter(|(_, lost)| !**lost)
                .map(|(symbol, _)| symbol)
                .collect(),
            sent_at,
        ),
        other => other,
    }
}

const BLOCK_FRAGMENTS: Split<NetworkMessage> = Split {
    fragments: message_fragments,
    keep: keep_fragments,
};

pub struct SimulatedNetwork {
    senders: Vec<mpsc::Sender<Connection>>,
    /// Each node's uplink, shared by all its outgoing links.
    uplinks: Vec<Arc<Uplink>>,
    /// Each node's downlink, shared by all its incoming links.
    downlinks: Vec<Arc<Uplink>>,
    /// Packet loss on every link; links are FIFO and lossless without it.
    loss: Option<Arc<Loss>>,
    latency: LatencyModel,
    jitter: Option<ExponentialJitter>,
    /// Every link a TCP-like byte stream instead (see [`tcp`]).
    tcp: Option<TcpConfig>,
    equivocators: HashMap<usize, Arc<Equivocator>>,
}

impl SimulatedNetwork {
    /// Panics on a `latency` that fails [`LatencyModel::validate`].
    pub fn new(committee: &Committee, latency: LatencyModel) -> (SimulatedNetwork, Vec<Network>) {
        latency.validate().expect("invalid latency model");
        let (networks, senders): (Vec<_>, Vec<_>) = committee
            .authorities()
            .map(|_| {
                let (sender, receiver) = mpsc::channel(16);
                (Network::new_from_raw(receiver), sender)
            })
            .unzip();
        let unlimited = || {
            senders
                .iter()
                .map(|_| Arc::new(Uplink::new(None)))
                .collect()
        };
        let (uplinks, downlinks) = (unlimited(), unlimited());
        (
            Self {
                senders,
                uplinks,
                downlinks,
                loss: None,
                latency,
                jitter: None,
                tcp: None,
                equivocators: HashMap::new(),
            },
            networks,
        )
    }

    /// Make `leaders` equivocate in their leader rounds; `leader_count` is the cohort size and
    /// `leader_election` the protocol's election policy.
    pub fn with_equivocating_leaders(
        mut self,
        leaders: &[usize],
        leader_count: usize,
        leader_election: LeaderElection,
    ) -> Self {
        let committee_size = self.senders.len();
        for &index in leaders {
            assert!(
                index < committee_size,
                "equivocating leader {index} is not in the committee"
            );
            let equivocator =
                Equivocator::new(index, committee_size, leader_count, leader_election);
            self.equivocators.insert(index, Arc::new(equivocator));
        }
        self
    }

    /// Give every node an uplink of `config`; without one, messages leave at once.
    pub fn with_uplink(mut self, config: Option<UplinkConfig>) -> Self {
        self.uplinks = self
            .senders
            .iter()
            .map(|_| Arc::new(Uplink::new(config.clone())))
            .collect();
        self
    }

    /// Drop packets on every link as `config` says, and carry datagrams.
    /// Give every node a downlink of `config`; without one, messages arrive at once.
    pub fn with_downlink(mut self, config: Option<DownlinkConfig>) -> Self {
        self.downlinks = self
            .downlinks
            .iter()
            .map(|_| Arc::new(Uplink::new(config.clone())))
            .collect();
        self
    }

    pub fn with_loss(mut self, config: Option<LossConfig>) -> Self {
        let nodes = self.senders.len();
        self.loss = config.map(|config| Arc::new(Loss::new(config, nodes)));
        self
    }

    /// Add `jitter` on top of every link's latency.
    pub fn with_jitter(mut self, jitter: Option<ExponentialJitter>) -> Self {
        self.jitter = jitter;
        self
    }

    /// Make every link a TCP-like byte stream of `config` (see [`tcp`]).
    pub fn with_tcp(mut self, config: Option<TcpConfig>) -> Self {
        self.tcp = config;
        self
    }

    pub async fn connect_all(&self) {
        for a in 0..self.senders.len() {
            for b in a + 1..self.senders.len() {
                self.connect(a, b).await
            }
        }
    }

    pub async fn connect_some<F: Fn(usize, usize) -> bool>(&self, should_connect: F) {
        for a in 0..self.senders.len() {
            for b in a + 1..self.senders.len() {
                if should_connect(a, b) {
                    self.connect(a, b).await
                }
            }
        }
    }

    /// A fresh endpoint for `node`, which restarts: the connections made from now on reach the
    /// returned [`Network`] instead of the one the node held before.
    pub fn renew(&mut self, node: usize) -> Network {
        let (sender, receiver) = mpsc::channel(16);
        self.senders[node] = sender;
        Network::new_from_raw(receiver)
    }

    /// Connect `node` to every other node `links` names.
    pub async fn connect_node<F: Fn(usize, usize) -> bool>(&self, node: usize, links: F) {
        for peer in 0..self.senders.len() {
            if peer != node && links(node, peer) {
                self.connect(node, peer).await
            }
        }
    }

    pub async fn connect(&self, a: usize, b: usize) {
        // `a_receiver` is what `a` hears, i.e. the `b -> a` direction.
        let (a_sender, a_receiver) = self.channel(b, a);
        let (b_sender, b_receiver) = self.channel(a, b);
        let (a_inbound, b_inbound) = (a_sender.clone(), b_sender.clone());
        let a_connection = Connection {
            peer_id: b,
            sender: self.outbound(a, b, b_sender, a_inbound),
            receiver: a_receiver,
        };
        let b_connection = Connection {
            peer_id: a,
            sender: self.outbound(b, a, a_sender, b_inbound),
            receiver: b_receiver,
        };
        let a = &self.senders[a];
        let b = &self.senders[b];
        a.send(a_connection).await.ok();
        b.send(b_connection).await.ok();
    }

    /// The `from -> to` direction of a link: a TCP-like stream, or a latency channel.
    fn channel(
        &self,
        from: usize,
        to: usize,
    ) -> (mpsc::Sender<NetworkMessage>, mpsc::Receiver<NetworkMessage>) {
        let link = self.latency.link(from, to).with_jitter(self.jitter);
        let (uplink, downlink) = (self.uplinks[from].clone(), self.downlinks[to].clone());
        let loss = self.link_loss(from, to);
        match &self.tcp {
            Some(config) => {
                tcp::channel(config.clone(), link, uplink, downlink, loss, stream_bytes)
            }
            None => Self::latency_channel(
                link,
                uplink,
                downlink,
                loss,
                message_bytes,
                Some(BLOCK_FRAGMENTS),
            ),
        }
    }

    /// The loss of the `from -> to` direction of a link.
    fn link_loss(&self, from: usize, to: usize) -> Option<LinkLoss> {
        self.loss.as_ref().map(|loss| LinkLoss {
            loss: loss.clone(),
            from,
            to,
        })
    }

    /// The `from -> to` link, routed through the equivocation shim when `from` equivocates.
    /// `inbound` is the `to -> from` direction of the same link, through which the shim
    /// reflects every twin back to `from` as if a peer had sent it (best effort).
    fn outbound(
        &self,
        from: usize,
        to: usize,
        sender: mpsc::Sender<NetworkMessage>,
        inbound: mpsc::Sender<NetworkMessage>,
    ) -> mpsc::Sender<NetworkMessage> {
        let Some(equivocator) = self.equivocators.get(&from).cloned() else {
            return sender;
        };
        let (shim_sender, mut shim_receiver) = mpsc::channel(16);
        SimulatorContext::spawn(async move {
            while let Some(message) = shim_receiver.recv().await {
                let (messages, reflected) = equivocator.rewrite(message, to);
                for message in messages {
                    if sender.send(message).await.is_err() {
                        return;
                    }
                }
                // Never await the reflection: `inbound` is the reverse queue of this very
                // link, which `from`'s own connection task drains, and that task may be
                // waiting on us. A dropped copy is harmless since every link reflects the
                // same twin and the block manager deduplicates it.
                if let Some(twin) = reflected
                    && let Err(error) = inbound.try_send(twin)
                {
                    tracing::debug!("Dropping reflected twin on the {from} -> {to} link: {error}");
                }
            }
        });
        shim_sender
    }

    /// A link that delays every message by its own latency, independently of those in flight,
    /// after it has left the sender's `uplink`; `size` gives a message's encoded bytes. While the
    /// uplink's buffer is full, the link takes no new message. A message that reaches the
    /// receiver's `downlink` is delivered once the downlink has received it, in the order of
    /// arrival over all the links into it. Without `loss` the link is FIFO: a message due before
    /// its predecessor waits behind it. With `loss` it carries datagrams: a message whose
    /// packets are not all delivered, or that finds the downlink's buffer full, is lost, and
    /// messages arrive in the order of their own delivery times; except that a message `split`
    /// cuts into fragments, one per packet, delivers those that arrive, at the last arrival.
    fn latency_channel<T: Send + 'static + Debug>(
        link: LinkLatency,
        uplink: Arc<Uplink>,
        downlink: Arc<Uplink>,
        loss: Option<LinkLoss>,
        size: fn(&T) -> u64,
        split: Option<Split<T>>,
    ) -> (mpsc::Sender<T>, mpsc::Receiver<T>) {
        let (buf_sender, mut buf_receiver) = mpsc::channel(16);
        let (sender, receiver) = mpsc::channel(16);
        SimulatorContext::spawn(async move {
            // Messages in flight by the time they next move (and order sent), with their bytes
            // and whether the downlink has taken them, and the timer of the first.
            let mut in_flight: BTreeMap<(Duration, u64), (T, u64, bool)> = BTreeMap::new();
            let mut sent = 0u64;
            let mut last_due = Duration::ZERO;
            let mut head_timer: Option<(Sleep, (Duration, u64))> = None;
            // Set while the uplink's buffer is full: when it will have room again.
            let mut drain_timer: Option<Sleep> = None;
            let mut open = true;
            loop {
                if head_timer.is_none()
                    && let Some((&key, _)) = in_flight.first_key_value()
                {
                    let delay = key.0.saturating_sub(SimulatorContext::time());
                    head_timer = Some((Sleep::new(delay), key));
                }
                if drain_timer.is_none() {
                    let wait = uplink.wait(SimulatorContext::time());
                    if !wait.is_zero() {
                        drain_timer = Some(Sleep::new(wait));
                    }
                }
                // Biased: an unbiased `select!` picks its branch from a process-seeded RNG.
                select! {
                    biased;
                    _ = async { (&mut head_timer.as_mut().expect("guarded").0).await },
                        if head_timer.is_some() =>
                    {
                        let (_, key) = head_timer.take().expect("guarded");
                        let (message, bytes, received) =
                            in_flight.remove(&key).expect("timer implies a head");
                        if !received {
                            let now = SimulatorContext::time();
                            let Some(done) = downlink.receive(now, bytes, loss.is_some()) else {
                                continue;
                            };
                            if done > now {
                                in_flight.insert((done, key.1), (message, bytes, true));
                                continue;
                            }
                        }
                        // A full inbox blocks the loop, so a stuck receiver stops the intake.
                        if sender.send(message).await.is_err() {
                            return;
                        }
                    }
                    _ = async { drain_timer.as_mut().expect("guarded").await },
                        if drain_timer.is_some() =>
                    {
                        drain_timer = None;
                    }
                    message = buf_receiver.recv(),
                        if open && in_flight.len() < MAX_IN_FLIGHT && drain_timer.is_none() =>
                    {
                        let Some(message) = message else {
                            open = false;
                            continue;
                        };
                        let now = SimulatorContext::time();
                        let mut bytes = size(&message);
                        let mut message = message;
                        let departure = uplink.send(now, bytes);
                        let latency = SimulatorContext::with_rng(|rng| link.sample(rng));
                        let mut due = departure + latency;
                        match &loss {
                            None => {
                                due = due.max(last_due);
                                last_due = due;
                            }
                            Some(loss) => {
                                match split.and_then(|split| {
                                    (split.fragments)(&message).map(|count| (split, count))
                                }) {
                                    Some((split, count)) => {
                                        let lost = SimulatorContext::with_rng(|rng| {
                                            loss.lost(now, count, rng)
                                        });
                                        if lost.iter().all(|lost| *lost) {
                                            continue;
                                        }
                                        if lost.iter().any(|lost| *lost) {
                                            message = (split.keep)(message, &lost);
                                            bytes = size(&message);
                                        }
                                    }
                                    None => {
                                        let packets = uplink.packets(bytes);
                                        if SimulatorContext::with_rng(|rng| {
                                            loss.drops(now, packets, rng)
                                        }) {
                                            continue;
                                        }
                                    }
                                }
                                due += SimulatorContext::with_rng(|rng| loss.delay(now, rng));
                            }
                        }
                        sent += 1;
                        let key = (due, sent);
                        // A datagram due before the current head becomes the head.
                        if head_timer.as_ref().is_some_and(|(_, head)| key < *head) {
                            head_timer = None;
                        }
                        in_flight.insert(key, (message, bytes, false));
                    }
                    else => return,
                }
            }
        });
        (buf_sender, receiver)
    }
}

#[cfg(test)]
mod tests {
    use std::{
        future::Future,
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
        time::Duration,
    };

    use dag::context::Ctx;
    use rand::{SeedableRng, rngs::StdRng};

    use super::{MAX_IN_FLIGHT, SimulatedNetwork};
    use crate::{
        context::SimulatorContext,
        executor::SimulatorExecutor,
        latency::LinkLatency,
        loss::{LinkLoss, Loss, LossConfig},
        uplink::{Uplink, UplinkConfig},
    };

    fn run(test: impl Future<Output = ()> + Send + 'static) {
        SimulatorExecutor::run(StdRng::seed_from_u64(0), test);
    }

    fn constant(latency: Duration) -> LinkLatency {
        LinkLatency::new(latency, Duration::ZERO..Duration::ZERO)
    }

    fn unlimited() -> Arc<Uplink> {
        Arc::new(Uplink::new(None))
    }

    /// Every message is 10 KB.
    fn ten_kb(_: &Duration) -> u64 {
        10_000
    }

    #[test]
    fn a_block_over_a_lossy_link_arrives_as_the_fragments_not_lost() {
        use dag::{
            authority::Authority,
            block::{Block, BlockReference},
            data::Data,
            sync::{
                fragments::{self, Inserted, Reassembly},
                network::NetworkMessage,
            },
        };
        run(async {
            let includes = (0..200)
                .map(|i| BlockReference::new_test(i % 50, 2))
                .collect();
            let block = Data::new(Block::new_for_test(Authority::new(1), 3, includes));
            let count = fragments::count(block.serialized_bytes().len());
            assert!(count >= 6);
            let (sender, mut receiver) = SimulatedNetwork::latency_channel(
                constant(Duration::from_millis(10)),
                unlimited(),
                unlimited(),
                Some(LinkLoss {
                    loss: Arc::new(Loss::new(LossConfig::new(0.3), 2)),
                    from: 0,
                    to: 1,
                }),
                super::message_bytes,
                Some(super::BLOCK_FRAGMENTS),
            );
            let (mut whole, mut partial) = (0, 0);
            let mut reassembly = Reassembly::default();
            for _ in 0..50 {
                sender
                    .send(NetworkMessage::Block(block.clone(), Default::default()))
                    .await
                    .unwrap();
            }
            drop(sender);
            while let Some(message) = receiver.recv().await {
                match message {
                    NetworkMessage::Block(..) => whole += 1,
                    NetworkMessage::Fragments(parts, _) => {
                        partial += 1;
                        assert!(!parts.is_empty() && parts.len() < count as usize);
                        for part in parts {
                            if let Inserted::Complete(b) =
                                reassembly.insert(part, Authority::new(0))
                            {
                                assert_eq!(b.reference(), block.reference());
                            }
                        }
                    }
                    other => panic!("{other:?}"),
                }
            }
            // At 30% loss per packet a block of six packets or more rarely arrives whole, and
            // never with none lost in all 50 sends.
            assert!(partial > 40, "{whole} whole, {partial} in part");
        });
    }

    #[test]
    fn a_message_arrives_after_its_transmission_and_the_latency() {
        run(async {
            let config = UplinkConfig::new(8.0); // one byte per microsecond
            let transmission = Duration::from_micros(config.wire_bytes(10_000));
            let uplink = Arc::new(Uplink::new(Some(config)));
            let latency = Duration::from_millis(100);
            let (sender, mut receiver) = SimulatedNetwork::latency_channel(
                constant(latency),
                uplink,
                unlimited(),
                None,
                ten_kb,
                None,
            );
            let sent_at = SimulatorContext::time();
            sender.send(sent_at).await.unwrap();
            receiver.recv().await.unwrap();
            let elapsed = SimulatorContext::time() - sent_at;
            assert!(elapsed.abs_diff(latency + transmission) < Duration::from_micros(2));
        });
    }

    #[test]
    fn links_of_one_uplink_share_its_rate() {
        run(async {
            let config = UplinkConfig::new(8.0);
            let transmission = Duration::from_micros(config.wire_bytes(10_000));
            let uplink = Arc::new(Uplink::new(Some(config)));
            let latency = Duration::from_millis(50);
            let (to_a, mut at_a) = SimulatedNetwork::latency_channel(
                constant(latency),
                uplink.clone(),
                unlimited(),
                None,
                ten_kb,
                None,
            );
            let (to_b, mut at_b) = SimulatedNetwork::latency_channel(
                constant(latency),
                uplink,
                unlimited(),
                None,
                ten_kb,
                None,
            );
            let sent_at = SimulatorContext::time();
            to_a.send(sent_at).await.unwrap();
            to_b.send(sent_at).await.unwrap();
            at_a.recv().await.unwrap();
            let first = SimulatorContext::time() - sent_at;
            at_b.recv().await.unwrap();
            let second = SimulatorContext::time() - sent_at;
            assert!(first.abs_diff(latency + transmission) < Duration::from_micros(2));
            assert!(second.abs_diff(latency + 2 * transmission) < Duration::from_micros(2));
        });
    }

    #[test]
    fn links_into_one_downlink_share_its_rate() {
        run(async {
            let config = UplinkConfig::new(8.0);
            let transmission = Duration::from_micros(config.wire_bytes(10_000));
            let downlink = Arc::new(Uplink::new(Some(config)));
            let latency = Duration::from_millis(50);
            let channel = || {
                SimulatedNetwork::latency_channel(
                    constant(latency),
                    unlimited(),
                    downlink.clone(),
                    None,
                    ten_kb,
                    None,
                )
            };
            let ((from_a, mut at_a), (from_b, mut at_b)) = (channel(), channel());
            let sent_at = SimulatorContext::time();
            from_a.send(sent_at).await.unwrap();
            from_b.send(sent_at).await.unwrap();
            at_a.recv().await.unwrap();
            let first = SimulatorContext::time() - sent_at;
            at_b.recv().await.unwrap();
            let second = SimulatorContext::time() - sent_at;
            // Both arrive after the latency; the downlink receives one, then the other.
            assert!(first.abs_diff(latency + transmission) < Duration::from_micros(2));
            assert!(second.abs_diff(latency + 2 * transmission) < Duration::from_micros(2));
        });
    }

    #[test]
    fn a_full_downlink_drops_datagrams() {
        run(async {
            let config = UplinkConfig {
                buffer_bytes: Some(25_000),
                ..UplinkConfig::new(8.0)
            };
            let downlink = Arc::new(Uplink::new(Some(config)));
            let (sender, mut receiver) = SimulatedNetwork::latency_channel(
                constant(Duration::ZERO),
                unlimited(),
                downlink,
                Some(LinkLoss {
                    loss: Arc::new(Loss::new(LossConfig::new(0.0), 2)),
                    from: 0,
                    to: 1,
                }),
                ten_kb,
                None,
            );
            for _ in 0..10 {
                sender.send(SimulatorContext::time()).await.unwrap();
            }
            drop(sender);
            let mut received = 0;
            while receiver.recv().await.is_some() {
                received += 1;
            }
            // Ten 10 KB messages arrive at once into a 25 KB buffer: the first and those that
            // fit behind it are received, the rest dropped.
            assert!((2..=4).contains(&received), "received {received}");
        });
    }

    #[test]
    fn a_lossy_link_drops_messages_and_reorders_them() {
        run(async {
            let link = LinkLatency::new(Duration::ZERO, Duration::ZERO..Duration::from_millis(100));
            let loss = LinkLoss {
                loss: Arc::new(Loss::new(LossConfig::new(0.2), 2)),
                from: 0,
                to: 1,
            };
            let (sender, mut receiver) = SimulatedNetwork::latency_channel(
                link,
                unlimited(),
                unlimited(),
                Some(loss),
                |_| 0,
                None,
            );
            let total = 1000u64;
            SimulatorContext::spawn(async move {
                for message in 0..total {
                    sender.send(message).await.unwrap();
                }
            });
            let mut received = Vec::new();
            while let Some(message) = receiver.recv().await {
                received.push(message);
            }
            // One packet each: a fifth are lost, and jitter of up to 100 ms reorders the rest.
            let lost = total as usize - received.len();
            assert!((150..250).contains(&lost), "{lost} of {total} lost");
            assert!(
                received.windows(2).any(|pair| pair[1] < pair[0]),
                "never reordered"
            );
        });
    }

    #[test]
    fn a_link_without_loss_keeps_the_order_despite_jitter() {
        run(async {
            let link = LinkLatency::new(Duration::ZERO, Duration::ZERO..Duration::from_millis(100));
            let (sender, mut receiver) = SimulatedNetwork::latency_channel(
                link,
                unlimited(),
                unlimited(),
                None,
                |_| 0,
                None,
            );
            SimulatorContext::spawn(async move {
                for message in 0..200u64 {
                    sender.send(message).await.unwrap();
                }
            });
            for expected in 0..200u64 {
                assert_eq!(receiver.recv().await, Some(expected));
            }
        });
    }

    #[test]
    fn a_full_uplink_buffer_holds_the_sender_back() {
        run(async {
            let config = UplinkConfig {
                buffer_bytes: Some(15_000),
                ..UplinkConfig::new(8.0)
            };
            let transmission = Duration::from_micros(config.wire_bytes(10_000));
            let uplink = Arc::new(Uplink::new(Some(config)));
            let (sender, mut receiver) = SimulatedNetwork::latency_channel(
                constant(Duration::ZERO),
                uplink,
                unlimited(),
                None,
                ten_kb,
                None,
            );
            let total = 30;
            let accepted = Arc::new(AtomicUsize::new(0));
            let counter = accepted.clone();
            SimulatorContext::spawn(async move {
                for _ in 0..total {
                    sender.send(SimulatorContext::time()).await.unwrap();
                    counter.fetch_add(1, Ordering::Relaxed);
                }
            });
            // The link takes a message only while the backlog fits in the buffer, so beyond the
            // messages its input channel holds, the sender waits for the uplink to drain.
            SimulatorContext::sleep(transmission / 4).await;
            let early = accepted.load(Ordering::Relaxed);
            assert!(early < total, "the buffer never held the sender back");
            for _ in 0..total {
                receiver.recv().await.unwrap();
            }
            // Holding the sender back loses no time: the uplink is busy throughout.
            let elapsed = SimulatorContext::time();
            assert!(elapsed.abs_diff(total as u32 * transmission) < Duration::from_micros(50));
        });
    }

    #[test]
    fn messages_are_delayed_independently() {
        run(async {
            let latency = Duration::from_millis(100);
            let (sender, mut receiver) = SimulatedNetwork::latency_channel(
                constant(latency),
                unlimited(),
                unlimited(),
                None,
                |_| 0,
                None,
            );
            // Ten messages, 10 ms apart: far faster than one per latency. The sender is
            // dropped with messages still in flight, which must be delivered all the same.
            SimulatorContext::spawn(async move {
                for _ in 0..10 {
                    sender.send(SimulatorContext::time()).await.unwrap();
                    SimulatorContext::sleep(Duration::from_millis(10)).await;
                }
            });
            let mut delivered = 0;
            while let Some(sent_at) = receiver.recv().await {
                let elapsed = SimulatorContext::time() - sent_at;
                assert!(latency <= elapsed && elapsed < latency + Duration::from_millis(1));
                delivered += 1;
            }
            assert_eq!(delivered, 10);
        });
    }

    #[test]
    fn jitter_preserves_the_order() {
        run(async {
            let jitter = Duration::ZERO..Duration::from_millis(100);
            let link = LinkLatency::new(Duration::ZERO, jitter);
            let (sender, mut receiver) = SimulatedNetwork::latency_channel(
                link,
                unlimited(),
                unlimited(),
                None,
                |_| 0,
                None,
            );
            SimulatorContext::spawn(async move {
                for message in 0..100 {
                    sender.send(message).await.unwrap();
                }
            });
            for expected in 0..100 {
                assert_eq!(receiver.recv().await, Some(expected));
            }
            assert_eq!(receiver.recv().await, None);
        });
    }

    #[test]
    fn a_stuck_receiver_pushes_back() {
        run(async {
            let (sender, mut receiver) = SimulatedNetwork::latency_channel(
                constant(Duration::ZERO),
                unlimited(),
                unlimited(),
                None,
                |_| 0,
                None,
            );
            let mut accepted = 0;
            while sender.try_send(accepted).is_ok() {
                accepted += 1;
                // Two 16-slot buffers and the message in hand: far below the in-flight window.
                assert!(accepted < 64, "the link never pushed back");
                SimulatorContext::sleep(Duration::from_millis(1)).await;
            }
            for expected in 0..accepted {
                assert_eq!(receiver.recv().await, Some(expected));
            }
            SimulatorContext::sleep(Duration::from_millis(1)).await;
            assert!(sender.try_send(accepted).is_ok());
        });
    }

    #[test]
    fn a_burst_is_bounded() {
        run(async {
            let latency = Duration::from_secs(1);
            let (sender, mut receiver) = SimulatedNetwork::latency_channel(
                constant(latency),
                unlimited(),
                unlimited(),
                None,
                |_| 0,
                None,
            );
            let sent = Arc::new(AtomicUsize::new(0));
            let counter = sent.clone();
            SimulatorContext::spawn(async move {
                for message in 0..2 * MAX_IN_FLIGHT {
                    sender.send(message).await.unwrap();
                    counter.fetch_add(1, Ordering::Relaxed);
                }
            });
            // Nothing is due yet: the link holds a full window and the sender is blocked.
            SimulatorContext::sleep(latency / 2).await;
            let in_flight = sent.load(Ordering::Relaxed);
            assert!((MAX_IN_FLIGHT..2 * MAX_IN_FLIGHT).contains(&in_flight));
            for expected in 0..2 * MAX_IN_FLIGHT {
                assert_eq!(receiver.recv().await, Some(expected));
            }
        });
    }
}
