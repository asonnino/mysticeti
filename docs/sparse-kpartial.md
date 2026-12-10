# Sparse K-partial DAG and its synchroniser

This document describes two additions to the DAG, the synchroniser and the simulator:

* **K-partial designs.** A replica admits a block once it holds the block's window to depth K,
  not its whole causal history. In the sparse variant, most blocks reference only their
  author's previous block and the leader blocks of the round below.
* **A synchroniser for lossy links.** It pulls missing blocks from the replicas that hold them,
  carries blocks as packet-sized fragments, and repairs lost fragments with coded symbols sized
  from an estimate of the loss.

It also covers how to run them, what the simulations measured, and what is still open.

Every option is off by default. With the default configuration a block is encoded and hashed
exactly as on `main`, and the stock protocols build, synchronise and commit as before.

The commit rule follows a Lean model whose safety and liveness are proved:
[`gdanezis/lean-dag`](https://github.com/gdanezis/lean-dag), `docs/kpartial-sparse.md`.

## 1. Where the code is

| Part | Code |
|---|---|
| Designs, block shape, validity | `dag::config::Design`, `dag::block` (`Shape`, `Block::verify`) |
| Claims and the window bitmap in blocks | `dag::block` (`Encode for Block`), `dag::window`, `dag::crypto::digest` |
| Building | `dag::core` (`try_new_block`, `ready_new_block`), `dag::config::BuildRule` |
| K-partial admission | `dag::core::block_manager` |
| Available sub-DAG | `dag::kpartial` (`AnchoredIn`, `AvailIn`, `FetchedIn`) |
| Commit rule | `consensus::sparse` |
| Output, memory, exclusion | `dag::consensus` (linearizer), `dag::core` (`cleanup`, exclusion) |
| Subscriptions, pull, answers | `dag::sync::synchronizer`, `dag::sync::net_sync`, `dag::sync::pull_control`, `dag::sync::queueing` |
| Fragments, coded symbols, loss estimate | `dag::sync::fragments`, `dag::sync::coding`, `dag::sync::loss` |
| UDP transport, pacing | `dag::sync::udp`, `dag::sync::network` |
| Events | `dag::events` |
| Simulated network | `simulator::{uplink, loss, network, tcp}` |
| Sweeps and analysis | `scripts/sparse/` |

## 2. The K-partial designs

`dag.design` selects the design:

```yaml
dag:
  design: stock                                    # the default
  design: {kpartial: {depth: 6, sparse: true}}     # K = 6; output depth D = K unless `output` is set
```

`depth` is K. `sparse: false` gives the dense K-partial design: blocks as under stock, admitted
and committed by the K-partial rules. The tests and sweeps run both rules of the code base on
these designs:
* Mysticeti, with n = 3f + 1 and the three-round row;
* Blue Bottle, with n = 5f + 1 and the two-round row.

### 2.1 Blocks

A block may carry two fields beyond the stock ones:
* `claims`: leader blocks of earlier rounds that the author claims are certified;
* `window`: an encoded bitmap of the block's window (§3.4).

A block with neither field is encoded and hashed exactly as a stock block. A block with either
field appends both to the encoding, after the stock fields (`Encode for Block`). The digest then
hashes them after their counts, so a block's claims cannot be read as references. The signature
covers the digest.

### 2.2 Validity

`Block::verify` checks the rules that need no leader schedule:
1. the author's latest block comes first among the references;
2. every other reference is one round below the block, at most one per author;
3. the references one round below form a quorum (a dense block), or they are the author's own
   block and at least one other (a sparse block);
4. every claim is below the block's round, at most one per slot.

On admission, `Core` also rejects:
* a sparse block that references a non-leader;
* a sparse block built by a leader;
* a claim for a slot that has no leader.

Under the stock design a block with claims is invalid.

### 2.3 Building

A replica builds a sparse block when all of the following hold:
* the design is sparse;
* the replica does not lead the round;
* its latest block is one round below;
* it holds every leader block of that round.

Otherwise it builds a dense block.

A block claims each leader block two rounds below it for which the replica holds votes from a
quorum. Under the three-round row, a decision-round block that claims the leader carries a
certificate for it, so a sparse Mysticeti DAG commits.

The builder makes only blocks that meet the validity rules. Under these designs the threshold
clock can move up on a single block of a higher round, and a builder that trusted it froze runs
over lossy links.

`dag.build: reactive` changes when a replica builds. It builds without the leader timeout in
three cases:
* f + 1 authors are a round ahead;
* the leader has moved past its round;
* the replica waits for votes only on a leader block it holds.

### 2.4 Admission

A held block is admitted when three conditions hold:
* its claims are backed by votes;
* a quorum of the round below is held;
* the window to depth K of each of its references is held, with every claim in that window
  backed.

Each held block records the depth to which its window is held.

A claim that the replica cannot back is resolved by asking the claimer for the votes
(`RequestVotes`). While K still reaches genesis, a block's references must also be admitted.

### 2.5 The commit rule

`consensus::sparse` decides leader slots as follows:
* A vote is a reference one round above the leader. A blamer is a block at that round that
  references no candidate.
* Certificates are votes under the two-round row and claims under the three-round row. There is
  no fast path.
* The indirect rule commits the least candidate that is certified, by the link size, in the
  available sub-DAG below the anchor. It skips the slot when no candidate is certified.
* The slot waits until that sub-DAG is held down to the certificates' round.

The available sub-DAG is computed in `dag::kpartial` and mirrors the Lean definitions
`AnchoredIn`, `AvailIn` and `FetchedIn`. It reads only rounds from 2K below the round asked for
up to the anchor.

There is one fast path in the computation. Within K rounds of the anchor, if the anchor's window
is held K rounds below the round asked for, the available sub-DAG is what the anchor reaches. With
it, a simulation at n = 50 and K = 6 costs about 1.3 times as much CPU as under stock.

### 2.6 Output, memory and exclusion

* **Output.** A committed leader outputs its available sub-DAG down to D rounds below it, less
  the blocks already output. The order is by round, then author, then digest. A leader whose
  sub-DAG is not yet held waits, and the leaders after it wait too.
* **Memory.** Blocks more than K + D rounds below the last decided leader leave memory; the WAL
  keeps them. Held blocks below that round that were never admitted are forgotten and no longer
  pulled.
* **Exclusion.** Once a leader of round r is output, an own block below round r − D that no
  leader output can never enter the ledger. Its transactions go into the replica's next block,
  and their latency counts from first submission. The metrics are `excluded_blocks_total` and
  `reproposed_transactions_total`; the event is `excluded`.

### 2.7 Restart and rejoin

The WAL records only the admitted blocks, in the order they were admitted. A restart therefore
recovers exactly the admitted blocks.

A replica that rejoins asks each peer for a stream of the peer's own blocks starting K + 2 rounds
below the peer's latest block. It asks for the history it skipped (`RequestOwnRange`) only once
it has built at the round of the first block that peer streamed.

A dense stock replica instead rebuilds every round it missed. It does not jump to the current
round, and the comparisons in §6 count that rebuild against stock.

### 2.8 Agreement with the Lean model

A simulation can record its events (§5.3). `scripts/sparse/lean_check.py` runs lean-dag's
`kpartial-check`, the executable rule proved equal to the Lean `NodeDecided`, on recorded runs.
It fails if any decision or output differs from the Lean rule.

On 168 K-partial runs at n = 10 the Rust code and the Lean rule agree on:
* 298,191 decisions, 522 of them by the indirect rule;
* 281,127 outputs.

The checker is too slow for traces at n = 50. `specs/lean-check.json` records small traces
(n = 4 and 7) that it checks in minutes.

## 3. The synchroniser

All of the following live under `dag.sync`, except UDP and pacing, which live under `dag`.

### 3.1 Subscriptions

**Backlog streaming.** Under stock, a peer streams a subscriber one batch of 10 of its own blocks
for each block it builds. A node that is behind therefore receives about 10 rounds of history per
round time. With `stream_backlog` the peer streams the subscriber's whole backlog, batch after
batch.

**Resubscription.** `resubscribe_ms` renews a subscription when no fresh block of the peer's own
has arrived for that long. A block counts as fresh if it was sent within 100 ms of being built,
by the peer's clock. Pull answers do not count, since they arrive later.

A peer whose stream is running ignores a renewal from a subscriber that is at most one round
behind. Without that, at 5% loss, renewals restarted streams and raised the upload by a third.

### 3.2 The pull

`pull` asks for a missing block from the replicas that hold it.

**Who holds a block.** The holders of a block are:
* the authors of the held blocks waiting for it;
* the authors of held blocks that wait on those.

This matters in a sparse DAG, where a block may be referenced only by its author's next block.
After each known holder has been asked twice, the replica asks every connected peer in turn. A
peer answers from every block it holds, admitted or not.

**When it asks.** The replica asks at once when it is behind (f + 1 authors are two rounds above
its quorum round), or when the block is two or more rounds below its quorum round. Otherwise it
asks after `timer_ms`. A request names up to 10 references. Each retry rotates to another holder
and backs off up to `retry_cap_ms`.

**Adaptive control.** `pull.adaptive` controls the pull like a congestion window:
* **Retry timeout.** A retry waits the smoothed response time plus `deviations` mean deviations.
  It samples only blocks that were requested once, and it doubles after `backoff_after` tries.
* **Window in flight.** The number of references in flight follows the queueing delay of
  arriving blocks, not timeouts, since loss alone causes timeouts.
* **Queueing delay.** Every block message carries its sender's clock at sending. For each peer,
  the least one-way delay over the last 60 s is the base, which cancels the offset between the
  two clocks. A block's delay above the base is queueing, as in LEDBAT.
* **Window updates.** Once per response time, if the mean queueing delay exceeds
  `queue_target_ms`, the window shrinks to 0.7 of itself. Otherwise it doubles until it first
  shrinks, and then grows by 20 references at a time.

**Per-peer limit.** A replica keeps at most one peer's request queue in flight to that peer. Its
turn over all peers starts at an offset that depends on the slot.

**Answers.** A connection hands a peer's requests to a responder task and keeps reading. The
responder queues up to 16 requests; a request beyond that is dropped, and the peer asks again.

### 3.3 Fragments

A block travels as fragments, one per packet (`sync::fragments`):
* Each fragment carries a 60 B header: the block reference, the index, the count and the block
  length.
* Every holder cuts a block the same way, so fragments from several senders combine.
* A block held in part is wanted at once, from the peer that sent its first fragments.
* The pull asks for the missing fragments (`RequestFragments`).
* A reassembled block that does not verify is dropped.

Reassembly holds at most 1024 partial blocks and 256 MiB of fragments. When either limit is
reached, it drops the partial blocks of the lowest rounds.

### 3.4 Window bitmaps

With `pull.bitmap`, a block of round r carries the slots (author, round) of the blocks it reaches
by references down to round r − K − 1. That is the window its K-partial admission needs; under
stock the depth is 6.

**Encoding.**
* The two top rows are not sent: the block's own round holds no block of the window, and the
  row below is given by the block's references.
* Each lower row is run-length encoded as itself or XORed with the row above, whichever is
  shorter. Raw bits are used when they are shorter still.

At n = 50 and K = 6, the median bitmap is 10 B for a dense block and about 36 B for a sparse one.

**Use.** For the 64 most recent blocks that are held but not admitted, a replica asks for every
slot of the window at which it holds no block (`RequestWindow`). It asks one block's slots in one
request, spread over the block's author and the authors of held blocks that reference it. A gap k
rounds deep is then found in one round trip rather than k.

The bitmap is a hint. The digest covers it, but validity ignores it.

### 3.5 Coded symbols

With `coding` set, replicas send repair symbols over the fragments of recent rounds
(`sync::coding`).

**Symbols.** A symbol covers a set of slots. It carries:
* the slot bitmap, in the encoding of §3.4;
* the fragment count of each slot;
* a seed;
* a payload of one packet.

Fragment i of slot s is in the symbol when a splitmix hash of (seed, s, i) is even. The payload
is the XOR of the fragments chosen. The coefficients must not be generated by a GF(2)-linear
generator: xorshift caps the rank of the coefficient vectors at 64.

**When symbols are sent.** The `trigger` decides; the default is `hybrid`. On building round r, a
replica sends a batch over rounds r − 2 and r − 1. On holding f + 1 whole blocks of round r, it
sends a batch over round r. A batch also covers blocks first held since the previous batch,
except those of the last `recent_ms`. With no trigger, a batch goes out after `idle_ms`.

**How many.** A batch over F fragments has `poisson_q999(loss · F) + margin` symbols. They go to
the peers in turn, with each sender starting at its own index.

**Decoding.**
* The unknowns are the missing fragments of blocks held in part, plus every fragment of covered
  blocks that are not held.
* The decoder eliminates over GF(2) with 64-bit bitsets, keeping for each row the symbols that
  produced it.
* A block whose fragments are all solved goes through the usual reassembly and verification.

The decoder also solves slots of which it holds nothing, once they fall below the replica's
latest own round. It then cuts the solved bytes at the end of the block encoding. This matters
because about 9% of sparse blocks carry no transactions and fit in one packet, so a receiver loses
them whole.

A block held in part is pulled only after `repair_ms`, so symbols can repair it first.

### 3.6 Adaptive sizing

`coding.adaptive` sizes symbols per receiver (`sync::loss`).

**Loss estimate.** A replica estimates the loss on its incoming links from the pushes of other
authors' own blocks:
* a push of c fragments of which r arrive counts c expected and c − r lost;
* a push whose previous block never arrived counts that block's fragments as lost.

Two decayed counts give a fast estimate (100 ms) and a slow one (2 s). The fast estimate is used
when it exceeds the slow one by 2 standard errors. The slow one restarts when the fast one
departs from it by 3.

**Reports.** Every message stamp carries a 2 B report: the loss, in units of 1/4000 and capped at
0.25, and the margin.

**Sizing.** Receiver j needs `(poisson_q999(p_j · F) + m_j) / (1 − p_j)` symbols, where p_j and
m_j come from j's latest report. A sender sends j its share of that need, divided among the
senders j heard from within `live_ms`.

**Margin.** A receiver doubles its margin after a quorum round in which it pulled a block that
symbols covered. It lowers the margin by 0.05 after a round without. The margin stays within 6 to
30.

### 3.7 UDP transport and pacing

With `dag.udp`, blocks, fragments and symbols travel as one datagram each, paced to `rate_mbps`
per replica with 2 ms bursts. Every other message stays on TCP. A datagram must come from the
address of the replica it names, or it is dropped.

Datagrams arrive in the sender's connection, as if read from TCP. When that connection's queue is
full, the datagram is dropped as a lost packet.

Datagrams are not authenticated beyond the source address. A forged fragment spoils its block
until the block is pulled whole.

`dag.pace_ms` spaces the blocks a replica builds at the frontier; catch-up is not paced.

## 4. Configuration

The best configuration measured, as a replica's `dag` parameters:

```yaml
dag:
  design: {kpartial: {depth: 6, sparse: true}}
  build: reactive
  sync:
    stream_backlog: true
    resubscribe_ms: 1000
    pull: {timer_ms: 100, adaptive: {}, bitmap: true}
    coding: {adaptive: {}}
  udp: {}          # real networks; the simulator models datagrams itself
```

`coding.virtual_payload` makes the simulator send symbols that hold the covered blocks instead
of their XOR, which saves the simulation's CPU. Replicas outside the simulator reject it.
`dag.udp.drop` drops received datagrams on purpose, for tests. `coding.trigger` keeps the other
triggers (`held`, `held-below`, `build`) for comparison.

## 5. Simulator and tools

### 5.1 Network model

* **Links.** Each node has an uplink and a downlink (`uplink`, `downlink`). Each is one queue at
  a fixed rate, shared by all of the node's links. A message leaves the sender's uplink, travels
  for the link's latency, and is delivered once the receiver's downlink has received it. A full
  uplink holds the sender back.
* **Loss.** With `loss` set, links carry datagrams: each packet is lost independently, and the
  receiver gets the fragments that arrive. A packet that finds the downlink's buffer full is
  dropped. The sources of loss are:

  | Field of `loss` | Loss |
  |---|---|
  | `packet_loss`, `steps` | every link; steps at once, or along a ramp |
  | `nodes` | what one node sends or receives, over a window of time |
  | `bursts` | Gilbert–Elliott on each node's access link |
  | `delay_steps` | from each step on, every message takes a further exponential delay |

* **Jitter.** `jitter` adds an exponential delay per message, capped.
* **TCP-like links.** With `tcp`, every link is TCP-like (`simulator::tcp`):
  * one ordered stream per direction, with head-of-line blocking;
  * retransmission by RACK, a tail loss probe and an RTO with backoff;
  * CUBIC congestion control, with a restart after idle.

  Acknowledgements are never lost, and the path is FIFO. The model is not yet calibrated against
  real TCP.
* **Geography.** `latency.geographic` takes an RTT matrix. The sweeps use the six AWS regions of
  `crates/simulator/examples/geography.yaml`.
* **Crashes.** `crashes` stops a node at `at_secs` and, with `restart_after_secs`, restarts it
  from its WAL. A replica that never crashes keeps its blocks in memory and writes no WAL.

### 5.2 Replica metrics

Replicas count the messages and bytes they send, by kind: `messages_sent_total` and
`message_bytes_sent_total`, with the label `kind`.

### 5.3 Events

`record_events: true` (or `local-testbed --record-events`) writes `events.ndjson` to the output
directory, one JSON object per line:

| `event` | Recorded |
|---|---|
| `built` | a node builds a block (with references, claims and size) |
| `admitted` | a node admits a block into its DAG |
| `held` | a node first holds a block whole, from a block message, fragments or decoding, and from which peer |
| `decided` | a node decides a slot (`fast-commit`, `slow-commit`, `indirect-commit-certificate`, `indirect-commit-weak`, `direct-skip`, `indirect-skip`) |
| `output` | a node outputs a committed leader, with the blocks in ledger order |
| `excluded` | a node settles an own block that no leader output within D rounds |

A block is named by `{"author", "round", "digest"}`, with the digest in hex. The same file is the
trace that the Lean checker reads. Runs are repeatable: the same seed gives the same events.

### 5.4 Sweeps

`scripts/sparse/sweep.py SPEC OUT` runs a grid of settings over seeds in parallel. It then
tabulates the runs with `analyse.py`. The measures are:
* admission delay;
* decision latency per leader slot, with a bootstrap interval for its p99;
* rounds and decisions by kind;
* bytes sent;
* for a rejoin, the times to build, vote, decide and catch up the ledger again.

A spec is a JSON file (`specs/smoke.json`) or the name of a generated spec. `specs/generate.py`
lists the names:

| Spec | What |
|---|---|
| `assess-compare`, `assess-rejoin` | baseline, best and the best with one option removed (§6.2, §6.3) |
| `ladder-compare`, `ladder-rejoin` | options added to the baseline one at a time (§6.3) |
| `downtime`, `downtime-long` | rejoin after 10 to 240 s down (§6.4) |
| `depth-probe`, `coding-span`, `jitter` | depth of missing blocks, coding span, jitter (§6.5) |
| `tcp-baseline-compare`, `tcp-baseline-rejoin` | the baseline over TCP-like links (§6.6) |

`sweep.py --prune` deletes each run's event log once the run is summarised. A full sweep at n = 50
writes about 300 MB of events per run.

`scripts/sparse/netem.sh` adds delay, jitter, loss and a rate limit to the local testbed's
traffic. It uses macOS dummynet and needs root.

## 6. Results

### 6.1 Setup

The sweeps use the following settings unless stated otherwise:
* n = 50, 30 simulated seconds, and 3 seeds (2 for rejoins);
* one leader per round;
* 100 transactions of 512 B per second per replica;
* links of 1 Gb/s with 4 MB buffers, both ways;
* uniform latency of 50 to 100 ms, except for the `aws` scenario.

Every scenario other than `reliable` also has 0.1% loss.

The scenarios are:

| Scenario | Setting |
|---|---|
| `reliable` | no loss |
| `loss 0.1%`, `1%`, `5%` | uniform packet loss |
| `jitter` | exponential delay of mean 20 ms per message |
| `aws` | the six-region AWS latencies, node i in region i mod 6 |
| `f crashed` | f nodes crashed at 1 s, spread so that round robin meets no two in a row |
| `outage 10 s` | node 1 down from 10 to 20 s |
| `step 2%`, `ramp 2%` | loss 2% from 10 to 20 s, as a step or along a ramp |
| `bursts` | Gilbert–Elliott: 5 s good, 0.5 s bad at 20% loss |
| `lossy receiver`, `lossy sender` | node 1 loses 10% of the packets it receives, or sends |
| `delay step` | a further 50 ms mean delay from 10 to 20 s |

The **baseline** is the stock DAG and building rule with a synchroniser modelled on Sui's
consensus-core:
* each replica subscribes to each peer's own blocks, and renews a subscription after 1 s of
  silence;
* it asks for a missing block at once, from the holders and then from every peer, and asks again
  every 2 s without backoff.

Sui's commit syncer is left out.

The **best** configuration is that of §4.

All runs in this section pass their agreement checks.

### 6.2 Baseline against best

Rounds built, decision p99 (ms) and upload per node (MB/s):

| Scenario | Mysticeti | Blue Bottle |
|---|---|---|
| reliable | 341→342, 290→291, 3.80→3.10 | 323→324, 200→199, 3.88→3.08 |
| loss 0.1% | 239→340, 1249→309, 3.83→3.21 | 258→322, 1096→224, 3.77→3.18 |
| loss 1% | 72→323, 4541→355, 3.58→3.53 | 50→305, 3426→260, 3.35→3.48 |
| loss 5% | 26→247, 15365→650, 5.99→4.29 | 25→227, 6769→447, 5.76→4.13 |
| jitter | 196→265, 1329→436, 3.56→3.44 | 184→244, 1162→324, 3.58→3.11 |
| aws | 211→437, 1724→334, 4.19→3.59 | 207→429, 1149→236, 3.80→3.56 |
| f crashed | 123→226, 2728→493, 1.42→1.54 | 114→199, 2330→500, 2.05→2.10 |
| outage 10 s | 244→340, 1270→314, 3.81→3.31 | 240→322, 1115→222, 3.80→3.31 |
| step 2% | 158→329, 4455→348, 3.87→3.44 | 164→308, 2904→262, 3.78→3.36 |
| ramp 2% | 111→329, 5673→339, 3.89→3.49 | 109→306, 3368→258, 3.62→3.41 |
| bursts | 39→296, 11773→757, 3.66→3.51 | 30→283, 7325→360, 3.36→4.82 |
| lossy receiver | 210→336, 3402→324, 3.93→3.31 | 215→317, 3725→237, 3.91→3.32 |
| lossy sender | 96→337, 2702→327, 3.48→3.29 | 73→319, 2305→246, 3.22→3.30 |
| delay step | 210→286, 1436→658, 3.69→3.49 | 209→269, 1114→438, 3.65→3.38 |

**Rejoin.** The table gives the seconds from the restart until the node builds again, and until
its ledger has caught up:

| Scenario | Mysticeti | Blue Bottle |
|---|---|---|
| loss 0.1%, down 10 s | build 4.3→0.4, ledger 4.3→1.3 | build 5.3→0.3, ledger 5.3→1.4 |
| loss 0.1%, down 60 s | build 7.8→0.3, ledger 7.8→3.2 | build 6.8→0.5, ledger 6.8→3.4 |
| loss 1%, down 10 s | build 4.6→0.5, ledger 4.6→1.6 | build 4.0→0.4, ledger 4.0→1.6 |
| loss 1%, down 60 s | build 11.5→0.4, ledger 11.5→4.3 | build 9.3→0.5, ledger 8.9→3.7 |

Without loss, the two configurations run the same rounds at the same p99, and the best uploads
18 to 21% less. Under the baseline, a block lost to a replica waits for the 2 s retry, and the
stock DAG admits nothing that depends on it until then.

### 6.3 What each option contributes

Two sweeps isolate the options:
* **Ablations** (`assess-*`) remove one option from the best.
* **The ladder** (`ladder-*`) adds the options to the baseline one at a time, in dependency
  order:
  1. our pull constants;
  2. pull control;
  3. the bitmap;
  4. coding;
  5. coding control;
  6. the reactive rule;
  7. K-partial admission;
  8. sparse blocks.

The table shows Mysticeti, ablations from the best, with rounds and decision p99 (ms), and the
upload for `reliable`:

| Scenario | best | −sparse | −kpartial | −bitmap | −coding | −coding control | −pull control | −reactive | −resubscribe | −backlog |
|---|---|---|---|---|---|---|---|---|---|---|
| reliable, upload | 3.10 | 4.12 | 4.09 | 3.08 | 2.81 | 3.42 | 3.10 | 3.10 | 3.10 | 3.10 |
| loss 1% | 323, 355 | 322, 347 | 323, 346 | 322, 371 | 142, 994 | 324, 368 | 323, 366 | 318, 364 | 244, 1086 | 322, 368 |
| loss 5% | 247, 650 | 234, 501 | 235, 502 | 249, 551 | 84, 1534 | 147, 1203 | 248, 517 | 245, 600 | 131, 1398 | 245, 503 |
| bursts | 296, 757 | 301, 500 | 300, 470 | 299, 696 | 159, 1474 | 242, 955 | 290, 821 | 259, 1212 | 280, 966 | 297, 700 |
| f crashed | 226, 493 | 224, 495 | 225, 490 | 224, 642 | 105, 1323 | 232, 644 | 226, 492 | 226, 493 | 178, 1209 | 224, 613 |

The next table shows the rejoin at 1% loss after 60 s down, with the seconds to building again
and to the ledger caught up:

| | best | −sparse | −kpartial | −bitmap | −coding | −coding control | −pull control | −reactive | −resubscribe | −backlog |
|---|---|---|---|---|---|---|---|---|---|---|
| Mysticeti | 0.4 / 4.3 | 0.5 / 4.8 | 6.7 / 6.7 | 0.6 / 3.9 | 0.4 / 4.1 | 0.7 / 3.8 | 0.6 / 6.4 | 0.4 / 3.5 | 0.6 / 3.2 | 10.6 / 10.6 |
| Blue Bottle | 0.5 / 3.7 | 0.6 / 5.1 | 4.4 / 4.4 | 0.3 / 3.7 | 0.4 / 6.0 | 0.7 / 3.8 | 0.3 / 8.1 | 0.5 / 3.7 | 0.5 / 7.6 | 9.8 / 10.0 |

What the two sweeps show:

* **Coding** brings back the rounds lost to loss. On the ladder, adding coding raises Mysticeti
  at 1% loss from 127 to 323 rounds. With coding removed from the best, Mysticeti at 1% loss runs
  142 rounds, and p99 is 1.4 to 3 times the best's in every lossy scenario. Coding costs 10 to 18%
  of the upload without loss.
* **Coding control** (adaptive sizing) is needed at 5% loss and under bursts, where symbols sized
  for 1% are too few:
  * at 5% loss, without it Mysticeti runs 147 rounds against 247, and Blue Bottle 81 against 227;
  * without loss, it uploads 9 to 10% less than fixed sizing.
* **Resubscription** is the second largest contribution. Without it, a subscription that falls
  silent is not renewed, and that peer's blocks arrive only by pull and symbols. With f crashed,
  Blue Bottle then runs 87 rounds against 199.
* **Sparse blocks** cut the upload by a quarter (4.12 → 3.10 MB/s without loss). They raise p99 at
  5% loss (501 → 650 ms) and under bursts (about 490 → 757 ms). For Blue Bottle they also raise
  p99 with f crashed (400 → 500 ms).
* **K-partial admission** shows in the rejoin. A replica builds again 0.2 to 0.6 s after its
  restart, against 0.9 to 6.7 s under the stock DAG, which first needs the whole causal history.
* **Backlog streaming** matters only in the rejoin. Without it, a node down 60 s takes about 10 s
  to build again.
* **Pull control** matters in the K-partial rejoin after 60 s down. At 1% loss, without it the
  ledger takes 6.4 to 8.1 s to catch up, against 3.7 to 4.3 s. In the scenarios it changes nothing beyond the
  spread of seeds.
* **The reactive rule** matters under bursts (Mysticeti p99 1212 → 757 ms) and under the delay
  step.
* **Window bitmaps** change no scenario beyond the spread of seeds, except Mysticeti with f
  crashed (p99 642 → 493 ms). On the ladder, before coding, adding them costs rounds at 0.1% loss.
* **Our pull constants.** A 100 ms timer, rather than asking at once, costs 8 to 26% of the rounds
  at light loss before coding is added. It helps at heavy loss, and it shortens every rejoin.

The ablations and the ladder agree for coding, coding control, K-partial admission and sparse
blocks. Options that cover for each other show little when removed alone: the pull and the
symbols both repair a lost block. Coding needs the pull, so no ablation removes the pull.

### 6.4 Rejoin against the downtime

The table shows Mysticeti at 0.1% loss, with the mean seconds after the restart to building at
the others' round and to the ledger caught up. Runs at 120 s down use 6 seeds; runs at 240 s down
use 2 or 3.

| Configuration | 10 s | 30 s | 60 s | 120 s | 240 s |
|---|---|---|---|---|---|
| baseline | 4.3 / 4.3 | 6.2 / 6.2 | 7.8 / 7.8 | 8.8 / 8.8 | — |
| stock DAG, best synchroniser | 0.9 / 0.9 | 2.3 / 2.3 | 3.9 / 3.9 | 7.2 / 7.2 | 14.4 / 14.4 |
| dense K-partial | 0.2 / 1.5 | 0.5 / 2.6 | 0.3 / 4.3 | 0.3 / 7.8 | 0.5 / 14.7 |
| sparse K-partial (best) | 0.4 / 1.3 | 0.3 / 2.2 | 0.3 / 3.2 | 0.3 / 7.4 | 0.4 / 14.3 |

* **Building.** Under K-partial admission a replica builds again 0.2 to 0.8 s after its restart,
  whatever the downtime. Under the stock DAG, building waits for the ledger, which grows by about
  60 ms per second down.
* **Ledger, dense K-partial.** The ledger catches up 0.1 to 0.6 s later than under the stock DAG,
  and this delay does not grow with the downtime. Of the delay:
  * most comes from history filling the 4 MB downlink buffer while recent blocks arrive, so that
    datagrams are dropped and pulled again; with a 400 MB buffer the delay falls from 0.5 to
    0.2 s;
  * the rest comes from asking for the skipped history only after building at the peer's round.

  Asking for the history earlier, or in chunks, did not remove the delay; chunks lengthened long
  rejoins severalfold.
* **Ledger, sparse.** The ledger time varies with the seed. At 120 s down, four seeds catch up
  about 1 s before the stock DAG and two catch up 2.2 and 3.5 s after it. The slow seeds have not
  been traced.

### 6.5 Coding span and jitter

**Depth of missing blocks.** Under the best configuration, almost every block a node lacks is
missing at depth 0 or 1 below its own round:
* at depth 2: 0.17% of blocks held at 1% loss, and 2.6% under bursts;
* at depth 3 or more: 0.063% of blocks under bursts.

**Coding span.** Widening `coding.span` from 2 to 3 or 4 rounds leaves rounds and p50 as they
are. It raises p99 at 1% and 5% loss (at 5%: 663 → 777 → 935 ms) and raises the upload by up to
14%. The default stays at 2.

**Jitter.** Jitter slows every configuration alike, since a round waits for the (2f + 1)-th
block:
* up to 20 ms mean, every configuration is within a few per cent of the others;
* at 50 ms without the reactive rule, p99 is bimodal across seeds and near 1300 ms;
* at 50 ms with the reactive rule, p99 is 714 to 753 ms.

Under 50 ms or more of jitter, coding control uploads more than fixed sizing (3.80 against
3.61 MB/s at 50 ms), the reverse of the case without jitter. A plausible cause, not checked, is
that late fragments count as lost.

### 6.6 The baseline over TCP

This is the baseline with TCP-like links and without resubscription. Over TCP, resubscription
livelocks a rejoin: each renewal makes the peer stream its blocks again behind the copy still in
its send buffer.

* **Without loss**, TCP changes nothing (Mysticeti 342 rounds, against 341 over datagrams).
* **Rounds under loss.** The TCP baseline runs fewer rounds than the datagram baseline in 22 of
  the 26 lossy rows. At 1% loss Mysticeti runs 55 against 71, and at 5% loss 11 against 26.
* **Latency under loss.** Under heavy loss p50 is lower over TCP, since a lost packet costs a
  retransmission rather than a pull. p99 is higher in 14 rows (1% loss: 10.2 against 4.5 s),
  because a stream held behind a lost segment delays whole rounds.
* **Rejoin.** After 60 s down at 0.1% loss, the node takes 13.2 s over TCP against 7.8 s over
  datagrams. At 1% loss it does not catch up within 25 s.
* The best configuration is ahead of the baseline over either transport in every lossy row.

### 6.7 A real network

On the local testbed under `netem.sh`, the settings were 40 ms one way, 1% loss, a 1500 B MTU
and `pace_ms` 50. The best configuration over UDP decided at p50 / p99 of 158 / 377 ms, against
324 / 1551 ms for the baseline over TCP. This is one run and not yet a sweep.

## 7. What we learned

* **Model loss per packet, not per message.** The simulator first lost a block whole when one of
  its packets was lost. Most of the K-partial designs' early gains under loss came from that
  model. With fragments, the stock DAG recovers as well, and the remaining differences are bytes
  and the rejoin.
* **Repair beats retry.** Under any loss, the stock DAG waits for every lost block. Coded symbols
  sized to the loss keep rounds near the loss-free rate up to 5% loss, for 10 to 20% more upload.
  A pull alone does not: a timer short enough to help under loss floods the network during a
  rejoin.
* **Small blocks are lost whole.** A sparse block without transactions fits in one packet. A
  receiver that lost it has no part to complete, and a leader that references it holds back the
  receiver's whole round. The decoder must also solve slots of which it holds nothing.
* **The rotation of receivers matters.** With symbol batches sent to the same few peers, repair
  failed. Spreading the batches over all peers turned 69 rounds into 123 to 130 at 1% loss.
* **Control the pull by delay, not by timeouts.** Under loss, timeouts fire without congestion. A
  window that follows the queueing delay of arriving blocks avoided a retry storm. With it, the
  answers sent during a rejoin fell from 137 MB to 3.6 MB.
* **A connection must not answer inline.** Two replicas that each waited for room on a full link
  to answer the other stopped reading for good. Answers now come from a separate task with a
  bounded queue.
* **Subscriptions need renewal by content.** A subscription lost on its way is detected by the
  absence of the peer's fresh own blocks, not by a quiet link. Without renewal, a lossy receiver's
  peers learned its blocks only by pull, seconds late.
* **K-partial admission pays in the rejoin.** Admission by a bounded window lets a restarted
  replica build and vote within half a second of any downtime. Sparse blocks save a quarter of
  the upload. In steady state neither changes rounds or latency much.
* **Determinism has to be designed in.** Hash-ordered maps in the store, the pull and the decoder
  made runs differ between processes. Repeatable runs need fixed orders throughout.

## 8. Limits and open questions

* **Send times are not signed.** The send time on block messages is not signed, so a Byzantine
  peer can fake queueing and throttle a replica's pull down to the minimum window. The window
  should follow the median of the per-peer queueing delays rather than their mean.
* **UDP is not authenticated.** Datagrams are checked only against the sender's address. A forged
  fragment spoils a block until it is pulled whole, and the forger is not identified.
* **Blocks of lagging nodes are excluded.** A block references other authors only one round
  below it. A node building about 2.5 rounds behind therefore has blocks that nothing but its own
  next block references, and they are excluded, up to 113 a run. Stock references such blocks two
  to four rounds above. Allowing references to older blocks changes the model's rule 1, so the
  Lean model should change first.
* **Sparse tails.** The sparse design has a higher p99 than dense K-partial at 5% loss, under
  bursts, and for Blue Bottle with f crashed. In those runs it decides more slots by the indirect
  rule.
* **Fewer commits under equivocation.** At n = 10 and K = 1000 with one equivocating leader, the
  K-partial designs committed about a fifth fewer slots than stock (1040 against 1320,
  Mysticeti). This is unexplained.
* **Slow rejoins on some seeds.** The sparse ledger catches up 2 to 6 s late on one seed in three
  after long downtimes (§6.4).
* **The TCP model is uncalibrated.** The TCP-like links keep the path FIFO, never lose
  acknowledgements and do not delay them. They have not been compared with the replica over real
  TCP under netem.
* **Simulation cost.** With coding, a simulation costs about twice the CPU time of one without.
  Most of it is the decoder's bookkeeping per symbol.
* **The digest's layout.** The stock digest hashes the references without their count, then the
  transactions with a length prefix each. Only those prefixes mark where the references end.
  Whether two different blocks can share a digest this way has not been checked. The layout
  predates this work; the claims and the window follow it, each after an explicit count.
