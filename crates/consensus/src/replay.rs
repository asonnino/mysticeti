// Copyright (c) Mysten Labs, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Counterfactual replay of the agreed window for the adaptive period.
//!
//! The window is the causal history of the interval's chain anchor (the
//! earliest chain-committed round of the interval, `Committer::complete_scans`)
//! restricted to the last `interval` rounds — agreed data at every honest
//! validator, whether or not the output has reached it. Each candidate period
//! reinterprets the window (`wl'(r) = w_async` iff `r % p' == 0`) and is scored
//! by the exact expected delay from a round to the output of its blocks, over
//! independent coins ([`expected_delay`]); the committer adopts the argmin with
//! hysteresis for the next interval. The score only ranks periods: the
//! committer forces period 1 on a stalled output.
//!
//! Purity is load-bearing: everything here is a function of the collected
//! [`Window`] alone — no [`BlockReader`] access after collection — and the
//! arithmetic is integer fixed point, so all honest validators compute
//! identical scores and period schedules. Three documented approximations,
//! all deterministic and uniform across candidates: the indirect rule checks
//! for a certificate anywhere in the window (the window is the real anchor's
//! history) instead of within the replayed anchor's own history; a slot never
//! committed in the window contributes the window top as its commit round
//! (deferring its rounds' output upward); and un-probed sync slots on rounds
//! executed async succeed independently at the probes' rate. The window's top
//! round holds only the anchor, so a slot decided at the top is never directly
//! committed.
//!
//! The canary leader wait writes the sync rule's evidence into the DAG on
//! async rounds, so only canaried rounds carry manufactured evidence. The
//! replay reads a sync slot exactly where its round executed under the leader
//! wait (a sync round, or a canaried one); on rounds executed async it probes
//! the candidate's canaried sync slots and extrapolates the probes' success
//! rate to its remaining sync slots there; probe successes are
//! certificates, so an adversary can only suppress them (under-adopting
//! sync, never over-adopting it). With no probes in the window the replay
//! falls back to exact whole-window evidence.

use std::{collections::HashSet, num::NonZeroU64, sync::Arc};

use dag::{
    authority::Authority,
    block::{Block, BlockReference, RoundNumber},
    committee::{Committee, StakeAggregator},
    data::Data,
    storage::BlockReader,
};

use crate::{leader::LeaderElector, protocol::Protocol};

/// The committed window: the anchor's causal history over the last
/// `interval` rounds, indexed per round. Collected once; the replay never
/// touches storage afterwards.
pub struct Window {
    floor: RoundNumber,
    top: RoundNumber,
    /// Blocks per round (index `round - floor`), sorted for determinism.
    rounds: Vec<Vec<Data<Block>>>,
    /// Per round (index `round - floor`), whether it executed as an async slot
    /// without the leader wait; all rounds until [`Window::record_execution`].
    executed_async: Vec<bool>,
}

/// Everything the replay needs besides the window itself; snapshotted from
/// [`Protocol`] at committer construction.
pub struct ReplayParams {
    pub committee: Arc<Committee>,
    pub direct_commit_quorum: u64,
    pub direct_skip_quorum: u64,
    pub certificate_quorum: u64,
    pub anchor_link_size: u64,
    pub merged_certificates: bool,
    pub sync_wave_length: RoundNumber,
    pub async_wave_length: RoundNumber,
    /// The execution-side canary schedule: only canaried rounds carry
    /// manufactured sync evidence, so the replay probes those and
    /// extrapolates to the rest (see [`choose_period`]).
    pub canary: Option<NonZeroU64>,
    /// The sync rule's leader schedule (round-robin, or a fixed leader).
    pub leader_elector: LeaderElector,
}

impl ReplayParams {
    pub fn from_protocol(protocol: &Protocol, committee: Arc<Committee>) -> Option<Self> {
        let schedule = protocol.steelhead?;
        let committee_len = committee.len();
        Some(Self {
            committee,
            direct_commit_quorum: protocol.direct_commit_quorum,
            direct_skip_quorum: protocol.direct_skip_quorum,
            certificate_quorum: protocol.certificate_quorum,
            anchor_link_size: protocol.anchor_link_size,
            merged_certificates: protocol.merged_certificates,
            sync_wave_length: schedule.sync_wave_length,
            async_wave_length: schedule.async_wave_length,
            canary: schedule.canary,
            leader_elector: LeaderElector::new(committee_len),
        })
    }

    /// Whether execution held the leader wait on `round` when it was an
    /// async slot — i.e. whether the round carries manufactured evidence.
    fn is_canaried(&self, round: RoundNumber) -> bool {
        self.canary
            .is_some_and(|canary| round.is_multiple_of(canary.get()))
    }
}

/// Collect the anchor's causal history restricted to the last `interval`
/// rounds. The single place the replay touches storage.
pub fn collect_window(block_reader: &BlockReader, anchor: &Data<Block>, interval: u64) -> Window {
    let top = anchor.round();
    let floor = top.saturating_sub(interval).max(1);
    let mut members: HashSet<BlockReference> = HashSet::new();
    let mut rounds: Vec<Vec<Data<Block>>> = vec![Vec::new(); (top - floor + 1) as usize];

    let mut stack = vec![anchor.clone()];
    members.insert(*anchor.reference());
    while let Some(block) = stack.pop() {
        for reference in block.includes() {
            if reference.round() < floor || !members.insert(*reference) {
                continue;
            }
            let include = block_reader
                .get_block(*reference)
                .expect("The anchor's causal history must be complete");
            stack.push(include);
        }
        rounds[(block.round() - floor) as usize].push(block);
    }
    for round in &mut rounds {
        round.sort_by_key(|block| (block.author(), block.reference().digest));
    }
    let executed_async = vec![true; rounds.len()];
    Window {
        floor,
        top,
        rounds,
        executed_async,
    }
}

impl Window {
    /// Record which rounds executed as async slots without the leader wait,
    /// from the agreed period schedule; the others carry real sync evidence.
    pub fn record_execution(&mut self, executed_async: impl Fn(RoundNumber) -> bool) {
        for (round, entry) in (self.floor..=self.top).zip(&mut self.executed_async) {
            *entry = executed_async(round);
        }
    }

    fn executed_async(&self, round: RoundNumber) -> bool {
        self.executed_async[(round - self.floor) as usize]
    }

    fn blocks_at(&self, round: RoundNumber) -> &[Data<Block>] {
        if round < self.floor || round > self.top {
            return &[];
        }
        &self.rounds[(round - self.floor) as usize]
    }

    /// The window index of the slot's leader block: the min digest among
    /// equivocating blocks (a Byzantine window must never panic here).
    fn leader_index(&self, author: Authority, round: RoundNumber) -> Option<u32> {
        self.blocks_at(round)
            .iter()
            .position(|block| block.author() == author)
            .map(|index| index as u32)
    }
}

/// An include within the window, packed: its index in its round, its author,
/// and its round as an offset from the floor.
#[derive(Clone, Copy)]
struct Link {
    index: u32,
    author: u16,
    round_offset: u16,
}

impl Link {
    fn round(self, floor: RoundNumber) -> RoundNumber {
        floor + self.round_offset as RoundNumber
    }

    fn author(self) -> Authority {
        Authority::new(self.author as u64)
    }
}

/// Every window block's includes at or above the floor, in order, in one flat
/// array (the window is closed above its floor).
struct WindowLinks {
    floor: RoundNumber,
    links: Vec<Link>,
    /// Per round, the flat index of its first block.
    round_starts: Vec<usize>,
    /// Per flat block, the index of its first link; one more entry at the end.
    block_starts: Vec<usize>,
}

impl WindowLinks {
    fn new(window: &Window) -> Self {
        let mut links = Vec::new();
        let mut round_starts = Vec::with_capacity(window.rounds.len());
        let mut block_starts = vec![0];
        for blocks in &window.rounds {
            round_starts.push(block_starts.len() - 1);
            for block in blocks {
                let includes = block.includes().iter();
                for include in includes.filter(|include| include.round() >= window.floor) {
                    let index = window
                        .blocks_at(include.round())
                        .binary_search_by_key(&(include.authority, include.digest), |peer| {
                            (peer.author(), peer.reference().digest)
                        })
                        .expect("the window holds every include above its floor");
                    links.push(Link {
                        index: index as u32,
                        author: u16::try_from(include.authority.index()).expect("committee size"),
                        round_offset: u16::try_from(include.round() - window.floor)
                            .expect("window span"),
                    });
                }
                block_starts.push(links.len());
            }
        }
        Self {
            floor: window.floor,
            links,
            round_starts,
            block_starts,
        }
    }

    /// The links of block `index` of `round`, in include order.
    fn of(&self, round: RoundNumber, index: usize) -> &[Link] {
        let block = self.round_starts[(round - self.floor) as usize] + index;
        &self.links[self.block_starts[block]..self.block_starts[block + 1]]
    }
}

/// No supported block.
const NONE: u32 = u32::MAX;

/// First-seen support of one target round, for every author at once:
/// `rows[round - target][block * n + author]` is the index of the target-round
/// block of `author` that `block` supports, or [`NONE`].
struct SupportTable {
    target: RoundNumber,
    committee_size: usize,
    rows: Vec<Vec<u32>>,
}

impl SupportTable {
    /// Mirrors the committer's DFS order: for each author, a block supports
    /// what its first include (in order) that is or supports its block does.
    fn new(
        window: &Window,
        links: &WindowLinks,
        committee_size: usize,
        target: RoundNumber,
        span_top: RoundNumber,
    ) -> Self {
        let mut authors: Vec<Authority> = window
            .blocks_at(target)
            .iter()
            .map(|block| block.author())
            .collect();
        authors.dedup();
        let present = authors.len();

        let mut rows: Vec<Vec<u32>> = Vec::new();
        for round in target..=span_top.min(window.top) {
            let blocks = window.blocks_at(round);
            let mut row = vec![NONE; blocks.len() * committee_size];
            if round == target {
                for (index, block) in blocks.iter().enumerate() {
                    row[index * committee_size + block.author().index()] = index as u32;
                }
            } else {
                for (index, supports) in row.chunks_exact_mut(committee_size).enumerate() {
                    let mut filled = 0;
                    for link in links.of(round, index) {
                        let link_round = link.round(window.floor);
                        if link_round < target {
                            continue;
                        }
                        if link_round == target {
                            let entry = &mut supports[link.author as usize];
                            if *entry == NONE {
                                *entry = link.index;
                                filled += 1;
                            }
                        } else {
                            let start = link.index as usize * committee_size;
                            let source = &rows[(link_round - target) as usize]
                                [start..start + committee_size];
                            for (entry, supported) in supports.iter_mut().zip(source) {
                                if *entry == NONE && *supported != NONE {
                                    *entry = *supported;
                                    filled += 1;
                                }
                            }
                        }
                        if filled == present {
                            break;
                        }
                    }
                }
            }
            rows.push(row);
        }
        Self {
            target,
            committee_size,
            rows,
        }
    }

    /// The target-round block of `author` that block `index` of `round` supports.
    fn supported(&self, round: RoundNumber, index: usize, author: Authority) -> u32 {
        self.rows[(round - self.target) as usize][index * self.committee_size + author.index()]
    }
}

/// Fixed-point expected rounds: one round (and probability one) is [`ONE`].
type Scaled = u128;

/// The fixed-point unit; `2^63` keeps every product of two values in `u128`.
const ONE: Scaled = 1 << 63;

/// Fixed-point product, truncating.
fn mul(left: Scaled, right: Scaled) -> Scaled {
    (left * right) >> 63
}

/// How one candidate leader of a slot resolves on the window's evidence; the
/// discriminant indexes [`RESOLUTIONS`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Resolution {
    /// Direct commit: decided and committed at the decision round.
    Commit = 0,
    /// Direct skip: decided at the skip round, never committed.
    Skip = 1,
    /// Undecided, indirect threshold present: decided and committed with its anchor.
    CertifiedUndecided = 2,
    /// Undecided, threshold absent: decided with its anchor, never committed.
    Undecided = 3,
}

const RESOLUTIONS: [Resolution; 4] = [
    Resolution::Commit,
    Resolution::Skip,
    Resolution::CertifiedUndecided,
    Resolution::Undecided,
];

/// One slot of the window under a candidate period: the law of its resolution.
#[derive(Debug, PartialEq, Eq)]
enum Slot {
    /// Decided above the window top: identical for every candidate.
    Clipped,
    Open {
        wave_length: RoundNumber,
        decision_round: RoundNumber,
        skip_round: RoundNumber,
        /// Fixed-point probability of each resolution; zero weights dropped.
        outcomes: Vec<(Resolution, Scaled)>,
    },
}

/// The law of `counts` (indexed as [`RESOLUTIONS`]) out of `total`.
fn resolution_law(counts: [u128; 4], total: u128) -> Vec<(Resolution, Scaled)> {
    RESOLUTIONS
        .into_iter()
        .zip(counts)
        .filter(|(_, count)| *count > 0)
        .map(|(resolution, count)| (resolution, count * ONE / total))
        .collect()
}

/// Replay the window under `period` and return the expected total output
/// delay, in [`ONE`] units (comparable across candidates: same rounds).
#[cfg(any(test, feature = "test-utils"))]
pub fn replay(window: &Window, params: &ReplayParams, period: NonZeroU64) -> Scaled {
    period_score(window, params, &classify_window(window, params), period)
}

/// The expected total output delay of `period`, from the window's classes.
fn period_score(
    window: &Window,
    params: &ReplayParams,
    classes: &[RoundClasses],
    period: NonZeroU64,
) -> Scaled {
    expected_delay(
        &slots(window, params, classes, period),
        window.floor,
        window.top,
    )
}

/// The voting and decision rounds of a slot at `round` with `wave_length`.
fn slot_rounds(
    params: &ReplayParams,
    round: RoundNumber,
    wave_length: RoundNumber,
) -> (RoundNumber, RoundNumber) {
    let decision_round = round + wave_length - 1;
    let voting_round = if params.merged_certificates {
        decision_round
    } else {
        decision_round - 1
    };
    (voting_round, decision_round)
}

/// What every candidate period may ask of one round, classified once per
/// window; `None` where the decision round is above the top.
#[derive(Clone, Copy, Default)]
struct RoundClasses {
    /// Resolution counts over all candidates, at the async wave length.
    async_counts: Option<[u128; 4]>,
    /// The round-robin leader's resolution, at the sync wave length.
    sync_leader: Option<Resolution>,
    /// On canaried rounds, whether the round-robin leader has direct-commit
    /// evidence (a probe).
    sync_probe: Option<bool>,
}

/// Classify every round of the window once, for every candidate period.
fn classify_window(window: &Window, params: &ReplayParams) -> Vec<RoundClasses> {
    let links = WindowLinks::new(window);
    let committee_size = params.committee.len();
    let longest = params.sync_wave_length.max(params.async_wave_length);
    let shortest = params.sync_wave_length.min(params.async_wave_length);
    (window.floor..=window.top)
        .map(|round| {
            let mut classes = RoundClasses::default();
            if round + shortest - 1 > window.top {
                return classes;
            }
            let table =
                SupportTable::new(window, &links, committee_size, round, round + longest - 1);

            let (voting_round, decision_round) =
                slot_rounds(params, round, params.async_wave_length);
            if decision_round <= window.top {
                let mut counts = [0; 4];
                for author in params.committee.authorities() {
                    let resolution = classify_candidate(
                        window,
                        params,
                        &links,
                        &table,
                        author,
                        voting_round,
                        decision_round,
                    );
                    counts[resolution as usize] += 1;
                }
                classes.async_counts = Some(counts);
            }

            let (voting_round, decision_round) =
                slot_rounds(params, round, params.sync_wave_length);
            if decision_round <= window.top {
                // Known leader, offset 0: the sync rule's schedule.
                let leader = params.leader_elector.elect_leader(round);
                classes.sync_leader = Some(classify_candidate(
                    window,
                    params,
                    &links,
                    &table,
                    leader,
                    voting_round,
                    decision_round,
                ));
                // Only canaried rounds are probes.
                classes.sync_probe = params.is_canaried(round).then(|| {
                    window
                        .leader_index(leader, round)
                        .is_some_and(|leader_index| {
                            certificate_evidence(
                                window,
                                params,
                                &links,
                                &table,
                                leader,
                                leader_index,
                                voting_round,
                                decision_round,
                                params.direct_commit_quorum,
                            )
                        })
                });
            }
            classes
        })
        .collect()
}

/// The slots of the window under `period`, floor to top, read from its classes.
fn slots(
    window: &Window,
    params: &ReplayParams,
    classes: &[RoundClasses],
    period: NonZeroU64,
) -> Vec<Slot> {
    let classes_at = |round: RoundNumber| &classes[(round - window.floor) as usize];

    // Probe the canaried sync slots of `period`: those rounds carried the
    // execution-side leader wait, so their direct-commit evidence is honest.
    // No probe in the window (no canary, or every canaried round lands on an
    // async slot) falls back to exact whole-window evidence.
    let (succeeded, total) = (window.floor..=window.top)
        .filter(|round| !round.is_multiple_of(period.get()) && params.is_canaried(*round))
        .filter_map(|round| classes_at(round).sync_probe)
        .fold((0, 0), |(succeeded, total), success| {
            (succeeded + success as u128, total + 1)
        });
    let probes = (total > 0).then_some((succeeded, total));

    (window.floor..=window.top)
        .map(|round| {
            let is_async = round.is_multiple_of(period.get());
            let wave_length = if is_async {
                params.async_wave_length
            } else {
                params.sync_wave_length
            };
            let (voting_round, decision_round) = slot_rounds(params, round, wave_length);
            if decision_round > window.top {
                return Slot::Clipped;
            }

            let outcomes = if !is_async
                && !params.is_canaried(round)
                && window.executed_async(round)
                && let Some((succeeded, total)) = probes
            {
                // Un-probed sync slot on a round executed without the leader
                // wait: only canaried rounds carry manufactured evidence, so
                // extrapolate from the probes — commit at the decision round
                // with the probes' success rate, otherwise a direct skip.
                resolution_law([succeeded, total - succeeded, 0, 0], total)
            } else if is_async {
                let counts = classes_at(round)
                    .async_counts
                    .expect("decided in the window");
                resolution_law(counts, params.committee.len() as u128)
            } else {
                let resolution = classes_at(round)
                    .sync_leader
                    .expect("decided in the window");
                let mut counts = [0; 4];
                counts[resolution as usize] = 1;
                resolution_law(counts, 1)
            };
            Slot::Open {
                wave_length,
                decision_round,
                skip_round: voting_round,
                outcomes,
            }
        })
        .collect()
}

/// Look-ahead categories, two bits per round: where the anchor found from
/// that round decides relative to the threshold, or that there is none.
const BELOW: u32 = 0;
const AT_OR_ABOVE: u32 = 1;
const ABSENT: u32 = 2;

/// A resolution as the expectation reads it, top-down.
#[derive(Clone, Copy)]
enum Event {
    /// Decided at `decision`, and directly committed there iff `commits`.
    Direct {
        decision: RoundNumber,
        commits: bool,
    },
    /// Decided with the anchor found `wave_length` rounds up; committed with it iff `certified`.
    Indirect {
        wave_length: RoundNumber,
        certified: bool,
    },
}

impl Event {
    /// Read at threshold `x` under look-ahead `categories`: the category from
    /// this round, whether the slot decides below `x`, and whether it commits
    /// directly below `x`.
    fn step(self, categories: u32, x: RoundNumber) -> (u32, bool, bool) {
        let next = categories & 3;
        match self {
            Event::Direct {
                decision,
                commits: true,
            } => {
                let below = decision < x;
                (if below { BELOW } else { AT_OR_ABOVE }, below, below)
            }
            Event::Direct {
                decision,
                commits: false,
            } => (next, decision < x, false),
            Event::Indirect {
                wave_length,
                certified,
            } => {
                let anchor = (categories >> (2 * (wave_length - 1))) & 3;
                let category = if certified && anchor != ABSENT {
                    anchor
                } else {
                    next
                };
                (category, anchor == BELOW, false)
            }
        }
    }
}

/// The law of a slot's events; a slot committed at the top anchors nothing.
fn slot_events(slot: &Slot, top: RoundNumber) -> Vec<(Event, Scaled)> {
    let Slot::Open {
        wave_length,
        decision_round,
        skip_round,
        outcomes,
    } = slot
    else {
        let clipped = Event::Direct {
            decision: top,
            commits: false,
        };
        return vec![(clipped, ONE)];
    };
    outcomes
        .iter()
        .map(|&(resolution, probability)| {
            let event = match resolution {
                Resolution::Commit => Event::Direct {
                    decision: *decision_round,
                    commits: *decision_round < top,
                },
                Resolution::Skip => Event::Direct {
                    decision: *skip_round,
                    commits: false,
                },
                Resolution::CertifiedUndecided => Event::Indirect {
                    wave_length: *wave_length,
                    certified: true,
                },
                Resolution::Undecided => Event::Indirect {
                    wave_length: *wave_length,
                    certified: false,
                },
            };
            (event, probability)
        })
        .collect()
}

/// The exact expected total delay `Σ_r E[max(C_r, G_r)] − r` over
/// independent slot outcomes, where `C_r` is the first commit at or above `r`
/// and `G_r` the last decision below it.
///
/// `E[max(C_r, G_r)] − r = Σ_{x = r+1..=top} (1 − P(C_r < x ∧ G_r < x))`. For
/// each threshold `x`, a forward pass walks the slots top-down over a state of
/// look-ahead anchor categories plus a flag "some slot at or above commits
/// directly below `x`" (an indirect commit never precedes the direct commit it
/// inherits); a backward pass gives the probability that every slot below
/// decides below `x`. `O(R² · S)` for `R` rounds and `S` reachable states.
fn expected_delay(slots: &[Slot], floor: RoundNumber, top: RoundNumber) -> Scaled {
    let events: Vec<_> = slots.iter().map(|slot| slot_events(slot, top)).collect();
    let lookahead = slots
        .iter()
        .filter_map(|slot| match slot {
            Slot::Open { wave_length, .. } => Some(*wave_length as u32),
            Slot::Clipped => None,
        })
        .max()
        .unwrap_or(1);
    // The state packs two bits per look-ahead round plus the flag into a `u32`,
    // and the scratch table holds `2^(2w + 1)` states.
    assert!(
        lookahead <= 7,
        "wave length {lookahead} exceeds the DP state"
    );
    let width = 2 * lookahead;
    let mask = (1 << width) - 1;
    let flag = 1 << width;
    let start = (0..lookahead).fold(0, |categories, _| (categories << 2) | ABSENT);

    let mut total: Scaled = 0;
    let mut scratch: Vec<Option<Scaled>> = vec![None; 1 << (width + 1)];
    let mut touched: Vec<u32> = Vec::new();
    let mut below: Vec<Scaled> = vec![ONE; 1 << width];
    let mut current: Vec<Scaled> = vec![0; 1 << width];
    // `laws[i]` is the law of the state once slots `i..` are read.
    let mut laws: Vec<Vec<(u32, Scaled)>> = vec![Vec::new(); slots.len() + 1];
    laws[slots.len()].push((start, ONE));
    for x in floor + 1..=top {
        // Forward, top-down.
        for index in (0..slots.len()).rev() {
            let (lower, upper) = laws.split_at_mut(index + 1);
            for &(state, probability) in &upper[0] {
                let categories = state & mask;
                for &(event, weight) in &events[index] {
                    let (category, _, commits_below) = event.step(categories, x);
                    let mut next = ((categories << 2) & mask) | category | (state & flag);
                    if commits_below {
                        next |= flag;
                    }
                    let entry = &mut scratch[next as usize];
                    if entry.is_none() {
                        touched.push(next);
                    }
                    *entry = Some(entry.unwrap_or(0) + mul(probability, weight));
                }
            }
            let law = &mut lower[index];
            law.clear();
            law.extend(
                touched
                    .drain(..)
                    .map(|state| (state, scratch[state as usize].take().expect("touched"))),
            );
        }

        // Backward, bottom-up over the rounds below `x` (the others add
        // nothing): `below[c]` is the probability that every slot under the
        // current round decides below `x`, given look-ahead `c` there.
        below.fill(ONE);
        for (index, law) in laws.iter().enumerate().take((x - floor) as usize) {
            if index > 0 {
                for &(state, _) in law {
                    let categories = state & mask;
                    current[categories as usize] = events[index - 1]
                        .iter()
                        .filter_map(|&(event, weight)| {
                            let (category, decided_below, _) = event.step(categories, x);
                            let shifted = ((categories << 2) & mask) | category;
                            decided_below.then(|| mul(weight, below[shifted as usize]))
                        })
                        .sum();
                }
                std::mem::swap(&mut below, &mut current);
            }
            let output_below: Scaled = law
                .iter()
                .filter(|(state, _)| state & flag != 0)
                .map(|&(state, probability)| mul(probability, below[(state & mask) as usize]))
                .sum();
            total += ONE - output_below;
        }
    }
    total
}

/// Classify one candidate leader of the table's target round: direct commit,
/// direct skip, or undecided (left to the anchor), with or without the
/// indirect threshold.
fn classify_candidate(
    window: &Window,
    params: &ReplayParams,
    links: &WindowLinks,
    table: &SupportTable,
    author: Authority,
    voting_round: RoundNumber,
    decision_round: RoundNumber,
) -> Resolution {
    // Blames: voting-round window blocks supporting no block of this slot.
    let mut blames = StakeAggregator::new(params.direct_skip_quorum);
    for (index, block) in window.blocks_at(voting_round).iter().enumerate() {
        if table.supported(voting_round, index, author) == NONE
            && blames.add(block.author(), &params.committee)
        {
            return Resolution::Skip;
        }
    }

    let Some(leader_index) = window.leader_index(author, table.target) else {
        // No block and no blame quorum in the window: undecided, and the
        // anchor's commit is inherited.
        return Resolution::CertifiedUndecided;
    };

    let evidence = |quorum| {
        certificate_evidence(
            window,
            params,
            links,
            table,
            author,
            leader_index,
            voting_round,
            decision_round,
            quorum,
        )
    };
    if evidence(params.direct_commit_quorum) {
        Resolution::Commit
    } else if evidence(params.anchor_link_size) {
        // The window is the real anchor's history: the threshold is anchor-linked.
        Resolution::CertifiedUndecided
    } else {
        Resolution::Undecided
    }
}

/// Whether the window holds a `quorum` of certificate evidence for the
/// target-round block `leader_index` of `author` at the decision round: votes
/// (merged certificates) or blocks carrying a `certificate_quorum` of votes.
#[allow(clippy::too_many_arguments)]
fn certificate_evidence(
    window: &Window,
    params: &ReplayParams,
    links: &WindowLinks,
    table: &SupportTable,
    author: Authority,
    leader_index: u32,
    voting_round: RoundNumber,
    decision_round: RoundNumber,
    quorum: u64,
) -> bool {
    let blocks = window.blocks_at(decision_round);
    if params.merged_certificates {
        let mut votes = StakeAggregator::new(quorum);
        blocks.iter().enumerate().any(|(index, block)| {
            table.supported(decision_round, index, author) == leader_index
                && votes.add(block.author(), &params.committee)
        })
    } else {
        let mut carriers = StakeAggregator::new(quorum);
        blocks.iter().enumerate().any(|(index, block)| {
            let mut votes = StakeAggregator::new(params.certificate_quorum);
            let carries = links.of(decision_round, index).iter().any(|link| {
                link.round(window.floor) == voting_round
                    && table.supported(voting_round, link.index as usize, author) == leader_index
                    && votes.add(link.author(), &params.committee)
            });
            carries && carriers.add(block.author(), &params.committee)
        })
    }
}

/// Debug only: per round, the sync leader's class, its block's presence, the
/// window's block count, and the canary probes.
fn log_window_classes(window: &Window, params: &ReplayParams, classes: &[RoundClasses]) {
    let mut counts = [0; RESOLUTIONS.len()];
    let mut sync_classes = String::new();
    let mut leaders = String::new();
    let mut sizes = Vec::new();
    let mut probes = Vec::new();
    for (round, round_classes) in (window.floor..=window.top).zip(classes) {
        sync_classes.push(match round_classes.sync_leader {
            Some(resolution) => {
                counts[resolution as usize] += 1;
                ['C', 'S', 'K', 'U'][resolution as usize]
            }
            None => '.',
        });
        let leader = params.leader_elector.elect_leader(round);
        leaders.push(match window.leader_index(leader, round) {
            Some(_) => 'L',
            None => '-',
        });
        sizes.push(window.blocks_at(round).len().to_string());
        if let Some(success) = round_classes.sync_probe {
            probes.push(format!("{round}:{}", success as u8));
        }
    }
    tracing::debug!(
        "replay classes floor {} top {}: commit {} skip {} certified {} undecided {} \
        | sync {sync_classes} | leader {leaders} | blocks {} | probes {}",
        window.floor,
        window.top,
        counts[0],
        counts[1],
        counts[2],
        counts[3],
        sizes.join(","),
        probes.join(" "),
    );
}

/// Score every candidate period (powers of two up to `max_period`) and pick
/// the argmin, keeping `current` unless the best improves by more than the
/// hysteresis. Ties prefer the current period, then the larger candidate.
pub fn choose_period(
    window: &Window,
    params: &ReplayParams,
    current: NonZeroU64,
    max_period: NonZeroU64,
    epsilon_percent: u8,
) -> NonZeroU64 {
    let candidates = std::iter::successors(NonZeroU64::new(1), |p| {
        p.checked_mul(NonZeroU64::new(2).unwrap())
            .filter(|p| *p <= max_period)
    });

    let classes = classify_window(window, params);
    if tracing::enabled!(tracing::Level::DEBUG) {
        log_window_classes(window, params, &classes);
    }
    let mut best: Option<(Scaled, NonZeroU64)> = None;
    let mut current_score: Option<Scaled> = None;
    for candidate in candidates {
        let score = period_score(window, params, &classes, candidate);
        tracing::debug!(
            "replay window top {} candidate {candidate} score {:.3} rounds",
            window.top,
            score as f64 / ONE as f64
        );
        if candidate == current {
            current_score = Some(score);
        }
        best = match best {
            Some((best_score, _)) if best_score < score => best,
            Some((best_score, best_period)) if best_score == score && best_period > candidate => {
                best
            }
            _ => Some((score, candidate)),
        };
    }

    let (best_score, best_period) = best.expect("at least one candidate");
    let Some(current_score) = current_score else {
        return best_period;
    };
    if best_score * 100 < current_score * (100 - epsilon_percent as u128) {
        best_period
    } else {
        current
    }
}

#[cfg(test)]
mod tests {
    use std::{
        num::{NonZeroU64, NonZeroUsize},
        sync::Arc,
    };

    use dag::{
        authority::Authority,
        block::{Block, BlockReference, RoundNumber},
        committee::Committee,
        crypto::BlockDigest,
        storage::Storage,
        test_util::{build_dag, build_dag_layer, committee, drop_leader, insert_test_block},
    };

    use super::{
        ONE, ReplayParams, Resolution, Slot, Window, choose_period, classify_window,
        collect_window, expected_delay, mul, period_score, replay, resolution_law, slots,
    };
    use crate::protocol::{AdaptiveConfig, ConsensusProtocol, SteelheadPair};

    /// The slots of the window under `period`.
    fn window_slots(window: &Window, params: &ReplayParams, period: NonZeroU64) -> Vec<Slot> {
        slots(window, params, &classify_window(window, params), period)
    }

    const INTERVAL: u64 = 32;
    const MAX_PERIOD: u64 = 8;

    fn params(committee: &Arc<Committee>) -> ReplayParams {
        params_with_canary(committee, NonZeroU64::new(1))
    }

    fn params_with_canary(committee: &Arc<Committee>, canary: Option<NonZeroU64>) -> ReplayParams {
        let canary = canary.map_or(0, NonZeroU64::get);
        let pair = SteelheadPair::MysticetiMahiMahi;
        steelhead_params(committee, pair, 5, INTERVAL, MAX_PERIOD, canary)
    }

    /// Replay parameters of an adaptive Steelhead; `canary` 0 means none.
    fn steelhead_params(
        committee: &Arc<Committee>,
        pair: SteelheadPair,
        async_wave_length: RoundNumber,
        interval: u64,
        max_period: u64,
        canary: u64,
    ) -> ReplayParams {
        let spec = ConsensusProtocol::Steelhead {
            pair,
            period: None,
            async_wave_length,
            adaptive: Some(AdaptiveConfig {
                interval,
                max_period: NonZeroU64::new(max_period).unwrap(),
                epsilon_percent: 10,
            }),
            canary: NonZeroU64::new(canary),
            leader_count: NonZeroUsize::new(1).unwrap(),
        };
        let protocol = spec.to_protocol(committee).expect("valid protocol");
        ReplayParams::from_protocol(&protocol, committee.clone()).expect("steelhead protocol")
    }

    fn window_at(storage: &Storage, anchor: BlockReference) -> Window {
        let anchor = storage.block_reader().get_block(anchor).expect("anchor");
        collect_window(storage.block_reader(), &anchor, INTERVAL)
    }

    fn period(value: u64) -> NonZeroU64 {
        NonZeroU64::new(value).unwrap()
    }

    /// Build a DAG where every round's blocks exclude the previous round's
    /// round-robin leader block: the targeted-delay attack shape. The starved
    /// blocks exist in storage but never enter the anchor's causal history.
    fn build_leader_starved_dag(
        committee: &Arc<Committee>,
        storage: &mut Storage,
        depth: RoundNumber,
    ) -> Vec<BlockReference> {
        let n = committee.len() as u64;
        let mut references = build_dag(committee, storage, None, 0);
        for round in 1..=depth {
            let parents = if round == 1 {
                references.clone()
            } else {
                drop_leader(&references, Authority::new((round - 1) % n))
            };
            references = build_dag_layer(
                committee
                    .authorities()
                    .map(|authority| (authority, parents.clone()))
                    .collect(),
                storage,
            );
        }
        references
    }

    #[test]
    fn healthy_window_prefers_the_largest_period() {
        let committee = committee(4);
        let mut storage = Storage::new_for_test(&committee);
        let top = build_dag(&committee, &mut storage, None, 33);
        let window = window_at(&storage, top[0]);
        let params = params(&committee);

        let scores: Vec<_> = [1, 2, 4, 8]
            .map(|candidate| replay(&window, &params, period(candidate)))
            .to_vec();
        assert!(
            scores.windows(2).all(|pair| pair[1] < pair[0]),
            "healthy scores must strictly decrease with the period: {scores:?}"
        );

        let max_period = period(MAX_PERIOD);
        let chosen = choose_period(&window, &params, period(1), max_period, 10);
        assert_eq!(
            chosen, max_period,
            "healthy replay must adopt the largest period"
        );
        let chosen = choose_period(&window, &params, max_period, max_period, 10);
        assert_eq!(
            chosen, max_period,
            "the largest period must be stable when healthy"
        );
    }

    #[test]
    fn leader_starved_window_prefers_period_one() {
        let committee = committee(4);
        let mut storage = Storage::new_for_test(&committee);
        let top = build_leader_starved_dag(&committee, &mut storage, 33);
        let window = window_at(&storage, top[0]);
        let params = params(&committee);

        let scores: Vec<_> = [1, 2, 4, 8]
            .map(|candidate| replay(&window, &params, period(candidate)))
            .to_vec();
        assert!(
            scores.windows(2).all(|pair| pair[0] < pair[1]),
            "starved scores must strictly increase with the period: {scores:?}"
        );

        let max_period = period(MAX_PERIOD);
        let chosen = choose_period(&window, &params, max_period, max_period, 10);
        assert_eq!(
            chosen,
            period(1),
            "a starved replay must fall back to every-round async"
        );
    }

    #[test]
    fn hysteresis_holds_the_current_period() {
        let committee = committee(4);
        let mut storage = Storage::new_for_test(&committee);
        let top = build_dag(&committee, &mut storage, None, 33);
        let window = window_at(&storage, top[0]);
        let params = params(&committee);

        let max_period = period(MAX_PERIOD);
        // A near-total hysteresis threshold pins the current period even
        // though the largest candidate scores far better.
        let chosen = choose_period(&window, &params, period(1), max_period, 99);
        assert_eq!(chosen, period(1));
        // Without hysteresis, any strict improvement switches.
        let chosen = choose_period(&window, &params, period(1), max_period, 0);
        assert_eq!(chosen, max_period);
    }

    #[test]
    fn degenerate_window_keeps_the_current_period() {
        let committee = committee(4);
        let mut storage = Storage::new_for_test(&committee);
        // A window too shallow for any slot to decide: every candidate scores
        // identically (zero), so the period must not move.
        let top = build_dag(&committee, &mut storage, None, 1);
        let window = window_at(&storage, top[0]);
        let params = params(&committee);

        for current in [1, 2, MAX_PERIOD] {
            let chosen = choose_period(&window, &params, period(current), period(MAX_PERIOD), 10);
            assert_eq!(chosen, period(current));
        }
    }

    #[test]
    fn equivocating_leaders_do_not_panic() {
        let committee = committee(4);
        let mut storage = Storage::new_for_test(&committee);
        let round_3 = build_dag(&committee, &mut storage, None, 3);

        // Authority 2 equivocates at round 4 (two blocks, distinct parents and
        // digests); every round-5 block references both. (Authority 0 is the
        // storage's own authority, whose store rejects duplicate rounds.)
        let equivocator = Authority::new(2);
        let mut round_4 = build_dag_layer(
            committee
                .authorities()
                .map(|authority| (authority, round_3.clone()))
                .collect(),
            &mut storage,
        );
        let twin = Block::new_for_test(equivocator, 4, drop_leader(&round_3, Authority::new(1)))
            .with_digest(BlockDigest::from([7; 32]));
        round_4.push(insert_test_block(twin, &mut storage));
        let round_5 = build_dag_layer(
            committee
                .authorities()
                .map(|authority| (authority, round_4.clone()))
                .collect(),
            &mut storage,
        );
        let top = build_dag(&committee, &mut storage, Some(round_5), 12);

        let window = window_at(&storage, top[0]);
        let params = params(&committee);
        for candidate in [1, 2, 4, 8] {
            replay(&window, &params, period(candidate));
        }
        choose_period(&window, &params, period(MAX_PERIOD), period(MAX_PERIOD), 10);
    }

    /// Sparse-canary DAG: the previous round's leader is referenced only
    /// when that round was canaried (multiple of `canary`); starved
    /// otherwise. Models execution at period 1 with a sampled canary.
    fn build_sampled_canary_dag(
        committee: &Arc<Committee>,
        storage: &mut Storage,
        depth: RoundNumber,
        canary: u64,
    ) -> Vec<BlockReference> {
        let n = committee.len() as u64;
        let mut references = build_dag(committee, storage, None, 0);
        for round in 1..=depth {
            let previous = round - 1;
            let parents = if previous == 0 || previous.is_multiple_of(canary) {
                references.clone()
            } else {
                drop_leader(&references, Authority::new(previous % n))
            };
            references = build_dag_layer(
                committee
                    .authorities()
                    .map(|authority| (authority, parents.clone()))
                    .collect(),
                storage,
            );
        }
        references
    }

    #[test]
    fn sparse_canary_probes_enable_the_climb() {
        // Healthy network executed with canary 5: only every 5th round's
        // leader is referenced, yet the probe-aware replay must adopt the
        // largest period from those probes alone.
        let committee = committee(4);
        let mut storage = Storage::new_for_test(&committee);
        let top = build_sampled_canary_dag(&committee, &mut storage, 33, 5);
        let window = window_at(&storage, top[0]);

        let probed = params_with_canary(&committee, NonZeroU64::new(5));
        let chosen = choose_period(&window, &probed, period(1), period(MAX_PERIOD), 10);
        assert_eq!(chosen, period(MAX_PERIOD), "probes must certify the climb");
    }

    /// A DAG whose round-robin leaders of `delayed` rounds are never referenced.
    fn build_toggled_dag(
        committee: &Arc<Committee>,
        storage: &mut Storage,
        depth: RoundNumber,
        delayed: std::ops::RangeInclusive<RoundNumber>,
    ) -> Vec<BlockReference> {
        let n = committee.len() as u64;
        let mut references = build_dag(committee, storage, None, 0);
        for round in 1..=depth {
            let previous = round - 1;
            let parents = if delayed.contains(&previous) {
                drop_leader(&references, Authority::new(previous % n))
            } else {
                references.clone()
            };
            references = build_dag_layer(
                committee
                    .authorities()
                    .map(|authority| (authority, parents.clone()))
                    .collect(),
                storage,
            );
        }
        references
    }

    #[test]
    fn sync_rounds_score_a_skip_run_from_their_real_classes() {
        // Toggle pattern executed at the largest period: the leaders of rounds
        // 9..=24 are delayed, so half the canary probes fail. Extrapolated
        // independently, the probes hide the run; read from the sync rounds'
        // real classes, it must leave the largest period.
        let committee = committee(4);
        let mut storage = Storage::new_for_test(&committee);
        let top = build_toggled_dag(&committee, &mut storage, 33, 9..=24);
        let mut window = window_at(&storage, top[0]);
        let probed = params_with_canary(&committee, NonZeroU64::new(5));
        let largest = period(MAX_PERIOD);

        let extrapolated = choose_period(&window, &probed, largest, largest, 10);
        assert_eq!(extrapolated, largest, "independent probes hide the run");

        window.record_execution(|round| round.is_multiple_of(MAX_PERIOD));
        let real = choose_period(&window, &probed, largest, largest, 10);
        assert!(
            real < largest,
            "the real skips must leave the largest period"
        );
    }

    #[test]
    fn sync_rounds_ignore_clean_canary_probes() {
        // Canary pattern executed at the largest period: only every 11th
        // leader is referenced. Every probe succeeds, but the sync rounds' real
        // skip runs must leave the largest period.
        let committee = committee(4);
        let mut storage = Storage::new_for_test(&committee);
        let top = build_sampled_canary_dag(&committee, &mut storage, 33, 11);
        let mut window = window_at(&storage, top[0]);
        let probed = params_with_canary(&committee, NonZeroU64::new(11));
        let largest = period(MAX_PERIOD);

        window.record_execution(|round| round.is_multiple_of(MAX_PERIOD));
        let chosen = choose_period(&window, &probed, largest, largest, 10);
        assert!(
            chosen < largest,
            "the real skips must leave the largest period"
        );
    }

    #[test]
    fn starved_probes_stay_async() {
        // Fully starved DAG (no leader ever referenced): probes fail, so the
        // sampled canary must not climb.
        let committee = committee(4);
        let mut storage = Storage::new_for_test(&committee);
        let top = build_leader_starved_dag(&committee, &mut storage, 33);
        let window = window_at(&storage, top[0]);
        let probed = params_with_canary(&committee, NonZeroU64::new(5));
        let chosen = choose_period(&window, &probed, period(MAX_PERIOD), period(MAX_PERIOD), 10);
        assert_eq!(chosen, period(1));
    }

    #[test]
    fn window_excludes_blocks_outside_the_anchor_history() {
        let committee = committee(4);
        let mut storage = Storage::new_for_test(&committee);
        let top = build_leader_starved_dag(&committee, &mut storage, 10);

        let anchor = storage.block_reader().get_block(top[0]).expect("anchor");
        let window = collect_window(storage.block_reader(), &anchor, INTERVAL);
        // Each round below the top misses exactly the starved leader block.
        let n = committee.len() as u64;
        for round in 1..10 {
            let authors: Vec<_> = window
                .blocks_at(round)
                .iter()
                .map(|block| block.author())
                .collect();
            assert_eq!(
                authors.len(),
                committee.len() - 1,
                "round {round}: {authors:?}"
            );
            assert!(
                !authors.contains(&Authority::new(round % n)),
                "round {round}"
            );
        }
    }

    /// Reviewer C's BlueBottle window (n=16, authorities 5-7 crashed, honest
    /// round-12 pivot, interval 8): the exact expectations, and the move 4 → 1.
    #[test]
    fn reviewer_example_scores_the_exact_expectation() {
        let committee = committee(16);
        let mut storage = Storage::new_for_test(&committee);
        let crashed = [5, 6, 7].map(Authority::new);
        let mut references = build_dag(&committee, &mut storage, None, 0);
        for _ in 1..=12 {
            references = build_dag_layer(
                committee
                    .authorities()
                    .filter(|authority| !crashed.contains(authority))
                    .map(|authority| (authority, references.clone()))
                    .collect(),
                &mut storage,
            );
        }
        let pivot = references
            .iter()
            .find(|reference| reference.authority == Authority::new(0))
            .expect("honest pivot");
        let pivot = storage.block_reader().get_block(*pivot).expect("pivot");
        let window = collect_window(storage.block_reader(), &pivot, 8);
        let params = steelhead_params(&committee, SteelheadPair::BlueBottle, 3, 8, 4, 31);

        // 273994809/2^24, 2201/2^7 and 79/2^2 rounds, in 2^63 fixed point.
        let expected = [(1, 273994809 << 39), (2, 2201 << 56), (4, 79 << 61)];
        for (candidate, score) in expected {
            assert_eq!(
                replay(&window, &params, period(candidate)),
                score,
                "k={candidate}"
            );
        }
        assert_eq!(
            choose_period(&window, &params, period(4), period(4), 10),
            period(1)
        );
    }

    /// A BlueBottle leader with weak-quorum votes is left to the anchor as
    /// certified: the indirect threshold is `anchor_link_size`, not the strong quorum.
    #[test]
    fn bluebottle_indirect_rule_uses_the_anchor_link_size() {
        let committee = committee(10);
        let mut storage = Storage::new_for_test(&committee);
        let round_5 = build_dag(&committee, &mut storage, None, 5);
        let leader = Authority::new(5);
        // Six votes: below the strong quorum (9), at least the weak one (5);
        // four blames, short of a skip quorum.
        let round_6 = build_dag_layer(
            committee
                .authorities()
                .map(|authority| {
                    let parents = if authority.index() < 6 {
                        round_5.clone()
                    } else {
                        drop_leader(&round_5, leader)
                    };
                    (authority, parents)
                })
                .collect(),
            &mut storage,
        );
        let top = build_dag(&committee, &mut storage, Some(round_6), 12);
        let anchor = storage.block_reader().get_block(top[0]).expect("anchor");
        let window = collect_window(storage.block_reader(), &anchor, 16);
        let params = steelhead_params(&committee, SteelheadPair::BlueBottle, 3, 16, 4, 0);

        let slots = window_slots(&window, &params, period(4));
        let Slot::Open { outcomes, .. } = &slots[(5 - window.floor) as usize] else {
            panic!("round 5 decides inside the window");
        };
        assert_eq!(outcomes, &[(Resolution::CertifiedUndecided, ONE)]);
    }

    /// Seeded xorshift: deterministic randomness without a dev-dependency.
    struct Xorshift(u64);

    impl Xorshift {
        fn below(&mut self, bound: u64) -> u64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            self.0 % bound
        }
    }

    /// The replay's deterministic passes for one outcome (a resolution per
    /// open slot), in whole rounds.
    fn outcome_delay(
        slots: &[Slot],
        resolutions: &[Option<Resolution>],
        floor: RoundNumber,
        top: RoundNumber,
    ) -> u128 {
        let mut decisions = vec![top; slots.len()];
        let mut commits = vec![top; slots.len()];
        for index in (0..slots.len()).rev() {
            let (
                Slot::Open {
                    wave_length,
                    decision_round,
                    skip_round,
                    ..
                },
                Some(resolution),
            ) = (&slots[index], resolutions[index])
            else {
                continue;
            };
            match resolution {
                Resolution::Commit => {
                    decisions[index] = *decision_round;
                    commits[index] = *decision_round;
                }
                Resolution::Skip => decisions[index] = *skip_round,
                Resolution::CertifiedUndecided | Resolution::Undecided => {
                    let start = index + *wave_length as usize;
                    if let Some(anchor) = (start..slots.len()).find(|&j| commits[j] < top) {
                        decisions[index] = decisions[anchor];
                        if resolution == Resolution::CertifiedUndecided {
                            commits[index] = commits[anchor];
                        }
                    }
                }
            }
        }
        let mut output = top;
        let mut outputs = vec![top; slots.len()];
        for index in (0..slots.len()).rev() {
            output = output.min(commits[index]);
            outputs[index] = output;
        }
        let mut gate = 0;
        let mut delay = 0;
        for (index, round) in (floor..=top).enumerate() {
            delay += (outputs[index].max(gate) - round) as u128;
            gate = gate.max(decisions[index]);
        }
        delay
    }

    /// The expectation by enumerating every outcome; `None` above `limit` outcomes.
    fn brute_force(
        slots: &[Slot],
        floor: RoundNumber,
        top: RoundNumber,
        limit: usize,
    ) -> Option<u128> {
        let laws: Vec<Vec<(Option<Resolution>, u128)>> = slots
            .iter()
            .map(|slot| match slot {
                Slot::Clipped => vec![(None, ONE)],
                Slot::Open { outcomes, .. } => outcomes
                    .iter()
                    .map(|&(resolution, probability)| (Some(resolution), probability))
                    .collect(),
            })
            .collect();
        let count = laws
            .iter()
            .try_fold(1usize, |count, law| count.checked_mul(law.len()))?;
        if count > limit {
            return None;
        }
        let mut total = 0;
        for mut outcome in 0..count {
            let mut probability = ONE;
            let mut resolutions = Vec::with_capacity(laws.len());
            for law in &laws {
                let (resolution, weight) = law[outcome % law.len()];
                outcome /= law.len();
                probability = mul(probability, weight);
                resolutions.push(resolution);
            }
            total += probability * outcome_delay(slots, &resolutions, floor, top);
        }
        Some(total)
    }

    fn has_undecided(slots: &[Slot], top: RoundNumber) -> bool {
        slots.iter().any(|slot| match slot {
            Slot::Open {
                decision_round,
                outcomes,
                ..
            } => {
                *decision_round < top
                    && outcomes.iter().any(|(resolution, _)| {
                        matches!(
                            resolution,
                            Resolution::CertifiedUndecided | Resolution::Undecided
                        )
                    })
            }
            Slot::Clipped => false,
        })
    }

    /// Free slot tables (not necessarily realizable), heavy on undecided
    /// candidates; dyadic weights keep the fixed point exact.
    fn random_slots(rng: &mut Xorshift) -> (Vec<Slot>, RoundNumber, RoundNumber) {
        let top = 9 + rng.below(5);
        let floor = top - 8;
        let shapes = [(3, 5, false), (3, 4, false), (2, 3, true)];
        let (sync, asynchronous, merged) = shapes[rng.below(3) as usize];
        let candidate = [1, 2, 4][rng.below(3) as usize];
        let slots = (floor..=top)
            .map(|round| {
                let wave_length = if round % candidate == 0 {
                    asynchronous
                } else {
                    sync
                };
                let decision_round = round + wave_length - 1;
                if decision_round > top {
                    return Slot::Clipped;
                }
                let outcomes = if wave_length == sync && rng.below(10) < 3 {
                    let total = [1, 2, 4][rng.below(3) as usize];
                    let succeeded = rng.below(total + 1) as u128;
                    resolution_law([succeeded, total as u128 - succeeded, 0, 0], total as u128)
                } else {
                    let mut counts = [0; 4];
                    for _ in 0..4 {
                        counts[rng.below(4) as usize] += 1;
                    }
                    resolution_law(counts, 4)
                };
                let skip_round = if merged {
                    decision_round
                } else {
                    decision_round - 1
                };
                Slot::Open {
                    wave_length,
                    decision_round,
                    skip_round,
                    outcomes,
                }
            })
            .collect();
        (slots, floor, top)
    }

    /// A random n=4 DAG: each block drops up to one parent, often the leader.
    fn build_random_dag(
        committee: &Arc<Committee>,
        storage: &mut Storage,
        depth: RoundNumber,
        rng: &mut Xorshift,
    ) -> Vec<BlockReference> {
        let n = committee.len() as u64;
        let mut references = build_dag(committee, storage, None, 0);
        for round in 1..=depth {
            let previous = references.clone();
            references = build_dag_layer(
                committee
                    .authorities()
                    .map(|authority| {
                        let parents = match rng.below(4) {
                            0 | 1 if round > 1 => {
                                drop_leader(&previous, Authority::new((round - 1) % n))
                            }
                            2 if round > 1 => drop_leader(&previous, Authority::new(rng.below(n))),
                            _ => previous.clone(),
                        };
                        (authority, parents)
                    })
                    .collect(),
                storage,
            );
        }
        references
    }

    #[test]
    fn exact_delay_matches_brute_force() {
        let mut rng = Xorshift(0x9e37_79b9_7f4a_7c15);
        let mut compared = 0;
        let mut undecided = 0;
        for _ in 0..400 {
            let (slots, floor, top) = random_slots(&mut rng);
            if let Some(expected) = brute_force(&slots, floor, top, 1 << 16) {
                assert_eq!(expected_delay(&slots, floor, top), expected, "{slots:?}");
                compared += 1;
                undecided += has_undecided(&slots, top) as usize;
            }
        }

        // Realizable windows. At n = 4 without fractional probe rates (canary 0
        // or 1) the weights are dyadic and the match is exact; n = 7 and probe
        // rates are not, so those compare within a few truncations (a wrong
        // outcome of probability ≥ 4^-R would move the score by far more).
        const TOLERANCE: u128 = 1 << 24;
        for trial in 0..120 {
            let committee = committee([4, 7][trial % 2]);
            let mut storage = Storage::new_for_test(&committee);
            let depth = 11 + rng.below(8);
            let top = build_random_dag(&committee, &mut storage, depth, &mut rng);
            let anchor = top[rng.below(top.len() as u64) as usize];
            let anchor = storage.block_reader().get_block(anchor).expect("anchor");
            let window = collect_window(storage.block_reader(), &anchor, 10);
            let async_wave_length = [4, 5][trial / 2 % 2];
            let canary = rng.below(4);
            let pair = SteelheadPair::MysticetiMahiMahi;
            let params = steelhead_params(&committee, pair, async_wave_length, 10, 4, canary);
            for candidate in [1, 2, 4] {
                let slots = window_slots(&window, &params, period(candidate));
                let Some(expected) = brute_force(&slots, window.floor, window.top, 1 << 16) else {
                    continue;
                };
                let score = replay(&window, &params, period(candidate));
                let tolerance = if committee.len() == 4 && canary <= 1 {
                    0
                } else {
                    TOLERANCE
                };
                assert!(
                    score.abs_diff(expected) <= tolerance,
                    "{score} vs {expected}"
                );
                compared += 1;
                undecided += has_undecided(&slots, window.top) as usize;
            }
        }
        assert!(compared >= 500, "compared {compared}");
        assert!(undecided >= 100, "undecided {undecided}");
    }

    /// A Mysticeti (n=4) sync leader at round 5 with three votes and one
    /// blame; at the decision round, authority 0's block carries a certificate
    /// iff `carrier`, the others reference two votes only.
    fn mysticeti_leader_resolution(carrier: bool) -> Resolution {
        let committee = committee(4);
        let mut storage = Storage::new_for_test(&committee);
        let round_5 = build_dag(&committee, &mut storage, None, 5);
        let leader = Authority::new(1);
        let round_6 = build_dag_layer(
            committee
                .authorities()
                .map(|authority| {
                    let parents = if authority == Authority::new(3) {
                        drop_leader(&round_5, leader)
                    } else {
                        round_5.clone()
                    };
                    (authority, parents)
                })
                .collect(),
            &mut storage,
        );
        let two_votes = vec![round_6[0], round_6[1], round_6[3]];
        let round_7 = build_dag_layer(
            committee
                .authorities()
                .map(|authority| {
                    let parents = if carrier && authority == Authority::new(0) {
                        round_6.clone()
                    } else {
                        two_votes.clone()
                    };
                    (authority, parents)
                })
                .collect(),
            &mut storage,
        );
        let top = build_dag(&committee, &mut storage, Some(round_7), 12);
        let anchor = storage.block_reader().get_block(top[0]).expect("anchor");
        let window = collect_window(storage.block_reader(), &anchor, 16);
        let pair = SteelheadPair::MysticetiMahiMahi;
        let params = steelhead_params(&committee, pair, 5, 16, 8, 0);

        let slots = window_slots(&window, &params, period(8));
        let Slot::Open { outcomes, .. } = &slots[(5 - window.floor) as usize] else {
            panic!("round 5 decides inside the window");
        };
        let [(resolution, probability)] = outcomes[..] else {
            panic!("a known leader resolves one way: {outcomes:?}");
        };
        assert_eq!(probability, ONE);
        resolution
    }

    /// Unmerged certificates: one anchor-linked certificate leaves the leader
    /// to its anchor as certified; a direct commit needs a quorum of them.
    #[test]
    fn mysticeti_indirect_rule_needs_one_certificate() {
        assert_eq!(
            mysticeti_leader_resolution(true),
            Resolution::CertifiedUndecided
        );
        assert_eq!(mysticeti_leader_resolution(false), Resolution::Undecided);
    }

    /// A random DAG with real equivocation (distinct digests, never by the
    /// storage's own authority 0), shuffled includes, and includes reaching
    /// two rounds back.
    fn build_equivocating_dag(
        committee: &Arc<Committee>,
        storage: &mut Storage,
        depth: RoundNumber,
        rng: &mut Xorshift,
    ) -> Vec<BlockReference> {
        let mut layers = vec![build_dag(committee, storage, None, 0)];
        for round in 1..=depth {
            let previous = &layers[layers.len() - 1];
            let mut layer = Vec::new();
            for authority in committee.authorities() {
                let mut parents: Vec<_> = previous
                    .iter()
                    .copied()
                    .filter(|_| rng.below(4) != 0)
                    .collect();
                if parents.is_empty() {
                    parents.push(previous[0]);
                }
                if round >= 2 && rng.below(3) == 0 {
                    let older = &layers[layers.len() - 2];
                    parents.push(older[rng.below(older.len() as u64) as usize]);
                }
                for index in (1..parents.len()).rev() {
                    parents.swap(index, rng.below(index as u64 + 1) as usize);
                }
                let block = Block::new_for_test(authority, round, parents.clone());
                layer.push(insert_test_block(block, storage));
                if authority != Authority::new(0) && rng.below(5) == 0 {
                    parents.rotate_left(1);
                    parents.truncate(parents.len().max(2) - 1);
                    let digest = BlockDigest::from([(rng.below(250) + 1) as u8; 32]);
                    let twin = Block::new_for_test(authority, round, parents).with_digest(digest);
                    layer.push(insert_test_block(twin, storage));
                }
            }
            layers.push(layer);
        }
        layers.pop().expect("depth layers")
    }

    /// The support tables classify every window exactly as the per-author
    /// support maps did, equivocation and probes included, and every period
    /// scores bit-identically.
    #[test]
    fn window_classes_match_the_reference() {
        let mut rng = Xorshift(0x2545_f491_4f6c_dd1d);
        let mut compared = 0;
        for trial in 0..80 {
            let committee = committee([4, 7][trial % 2]);
            let mut storage = Storage::new_for_test(&committee);
            let depth = 14 + rng.below(8);
            let top = build_equivocating_dag(&committee, &mut storage, depth, &mut rng);
            let anchor = top[rng.below(top.len() as u64) as usize];
            let anchor = storage.block_reader().get_block(anchor).expect("anchor");
            let window = collect_window(storage.block_reader(), &anchor, 16);
            let (pair, async_wave_length) = if trial / 2 % 2 == 0 {
                (SteelheadPair::MysticetiMahiMahi, [4, 5][trial / 4 % 2])
            } else {
                (SteelheadPair::BlueBottle, 3)
            };
            let canary = rng.below(6);
            let params = steelhead_params(&committee, pair, async_wave_length, 16, 8, canary);
            let classes = classify_window(&window, &params);
            for candidate in [1, 2, 4, 8] {
                let expected = reference::classify_slots(&window, &params, period(candidate));
                assert_eq!(
                    slots(&window, &params, &classes, period(candidate)),
                    expected,
                    "trial {trial} period {candidate}"
                );
                assert_eq!(
                    period_score(&window, &params, &classes, period(candidate)),
                    reference::expected_delay(&expected, window.floor, window.top),
                    "trial {trial} period {candidate}"
                );
                compared += 1;
            }
        }
        assert_eq!(compared, 320);
    }

    /// The replay before the support tables, verbatim: one support map per
    /// candidate, and the DP reallocating its laws per threshold.
    mod reference {
        use std::{collections::HashMap, num::NonZeroU64};

        use dag::{
            authority::Authority,
            block::{Block, BlockReference, RoundNumber},
            committee::StakeAggregator,
            data::Data,
        };

        use super::super::{
            ABSENT, ONE, ReplayParams, Resolution, Scaled, Slot, Window, mul, resolution_law,
            slot_events,
        };

        pub fn expected_delay(slots: &[Slot], floor: RoundNumber, top: RoundNumber) -> Scaled {
            let events: Vec<_> = slots.iter().map(|slot| slot_events(slot, top)).collect();
            let lookahead = slots
                .iter()
                .filter_map(|slot| match slot {
                    Slot::Open { wave_length, .. } => Some(*wave_length as u32),
                    Slot::Clipped => None,
                })
                .max()
                .unwrap_or(1);
            let width = 2 * lookahead;
            let mask = (1 << width) - 1;
            let flag = 1 << width;
            let start = (0..lookahead).fold(0, |categories, _| (categories << 2) | ABSENT);

            let mut total: Scaled = 0;
            let mut scratch: Vec<Option<Scaled>> = vec![None; 1 << (width + 1)];
            let mut touched: Vec<u32> = Vec::new();
            let mut below: Vec<Scaled> = vec![ONE; 1 << width];
            let mut current: Vec<Scaled> = vec![0; 1 << width];
            for x in floor + 1..=top {
                let mut laws: Vec<Vec<(u32, Scaled)>> = vec![Vec::new(); slots.len() + 1];
                laws[slots.len()] = vec![(start, ONE)];
                for index in (0..slots.len()).rev() {
                    for &(state, probability) in &laws[index + 1] {
                        let categories = state & mask;
                        for &(event, weight) in &events[index] {
                            let (category, _, commits_below) = event.step(categories, x);
                            let mut next = ((categories << 2) & mask) | category | (state & flag);
                            if commits_below {
                                next |= flag;
                            }
                            let entry = &mut scratch[next as usize];
                            if entry.is_none() {
                                touched.push(next);
                            }
                            *entry = Some(entry.unwrap_or(0) + mul(probability, weight));
                        }
                    }
                    laws[index] = touched
                        .drain(..)
                        .map(|state| (state, scratch[state as usize].take().expect("touched")))
                        .collect();
                }

                below.fill(ONE);
                for (index, law) in laws.iter().enumerate().take(slots.len()) {
                    if index > 0 {
                        for &(state, _) in law {
                            let categories = state & mask;
                            current[categories as usize] = events[index - 1]
                                .iter()
                                .filter_map(|&(event, weight)| {
                                    let (category, decided_below, _) = event.step(categories, x);
                                    let shifted = ((categories << 2) & mask) | category;
                                    decided_below.then(|| mul(weight, below[shifted as usize]))
                                })
                                .sum();
                        }
                        std::mem::swap(&mut below, &mut current);
                    }
                    if floor + (index as RoundNumber) < x {
                        let output_below: Scaled = law
                            .iter()
                            .filter(|(state, _)| state & flag != 0)
                            .map(|&(state, probability)| {
                                mul(probability, below[(state & mask) as usize])
                            })
                            .sum();
                        total += ONE - output_below;
                    }
                }
            }
            total
        }

        /// First-seen support within the window: for each window block at rounds
        /// `target_round..=span_top`, which block of `(author, target_round)` it
        /// supports, mirroring the committer's DFS order via a bottom-up pass.
        fn support_map(
            window: &Window,
            author: Authority,
            target_round: RoundNumber,
            span_top: RoundNumber,
        ) -> HashMap<BlockReference, BlockReference> {
            let mut support: HashMap<BlockReference, BlockReference> = HashMap::new();
            for round in target_round..=span_top.min(window.top) {
                for block in window.blocks_at(round) {
                    let own = *block.reference();
                    if round == target_round {
                        if block.author() == author {
                            support.insert(own, own);
                        }
                        continue;
                    }
                    for include in block.includes() {
                        if include.round() < target_round {
                            continue;
                        }
                        if include.author_round() == (author, target_round) {
                            support.insert(own, *include);
                            break;
                        }
                        if let Some(supported) = support.get(include) {
                            support.insert(own, *supported);
                            break;
                        }
                    }
                }
            }
            support
        }

        fn classify_candidate(
            window: &Window,
            params: &ReplayParams,
            author: Authority,
            round: RoundNumber,
            voting_round: RoundNumber,
            decision_round: RoundNumber,
        ) -> Resolution {
            let leader_block = window
                .blocks_at(round)
                .iter()
                .filter(|block| block.author() == author)
                .min_by_key(|block| block.reference().digest);

            let support = support_map(window, author, round, decision_round);
            let leader_reference = leader_block.map(|block| *block.reference());

            let mut blames = StakeAggregator::new(params.direct_skip_quorum);
            let mut blame_quorum = false;
            for block in window.blocks_at(voting_round) {
                if !support.contains_key(block.reference())
                    && blames.add(block.author(), &params.committee)
                {
                    blame_quorum = true;
                    break;
                }
            }
            if blame_quorum {
                return Resolution::Skip;
            }

            let Some(leader_reference) = leader_reference else {
                return Resolution::CertifiedUndecided;
            };

            let evidence = |quorum| {
                certificate_evidence(
                    window,
                    params,
                    &support,
                    leader_reference,
                    voting_round,
                    decision_round,
                    quorum,
                )
            };
            if evidence(params.direct_commit_quorum) {
                Resolution::Commit
            } else if evidence(params.anchor_link_size) {
                Resolution::CertifiedUndecided
            } else {
                Resolution::Undecided
            }
        }

        fn certificate_evidence(
            window: &Window,
            params: &ReplayParams,
            support: &HashMap<BlockReference, BlockReference>,
            leader_reference: BlockReference,
            voting_round: RoundNumber,
            decision_round: RoundNumber,
            quorum: u64,
        ) -> bool {
            let is_vote =
                |block: &Data<Block>| support.get(block.reference()) == Some(&leader_reference);
            if params.merged_certificates {
                let mut votes = StakeAggregator::new(quorum);
                window
                    .blocks_at(decision_round)
                    .iter()
                    .any(|block| is_vote(block) && votes.add(block.author(), &params.committee))
            } else {
                let mut carriers = StakeAggregator::new(quorum);
                window.blocks_at(decision_round).iter().any(|block| {
                    let mut votes = StakeAggregator::new(params.certificate_quorum);
                    let carries = block.includes().iter().any(|include| {
                        include.round() == voting_round
                            && support.get(include) == Some(&leader_reference)
                            && votes.add(include.authority, &params.committee)
                    });
                    carries && carriers.add(block.author(), &params.committee)
                })
            }
        }

        fn probe_rate(
            window: &Window,
            params: &ReplayParams,
            period: NonZeroU64,
        ) -> Option<(u128, u128)> {
            let n = params.committee.len() as u64;
            let mut succeeded: u128 = 0;
            let mut total: u128 = 0;
            for round in window.floor..=window.top {
                if round.is_multiple_of(period.get()) || !params.is_canaried(round) {
                    continue;
                }
                let decision_round = round + params.sync_wave_length - 1;
                if decision_round > window.top {
                    continue;
                }
                let voting_round = if params.merged_certificates {
                    decision_round
                } else {
                    decision_round - 1
                };
                let author = Authority::new(round % n);
                let support = support_map(window, author, round, decision_round);
                let leader_reference = window
                    .blocks_at(round)
                    .iter()
                    .filter(|block| block.author() == author)
                    .min_by_key(|block| block.reference().digest)
                    .map(|block| *block.reference());
                total += 1;
                if let Some(leader_reference) = leader_reference
                    && certificate_evidence(
                        window,
                        params,
                        &support,
                        leader_reference,
                        voting_round,
                        decision_round,
                        params.direct_commit_quorum,
                    )
                {
                    succeeded += 1;
                }
            }
            (total > 0).then_some((succeeded, total))
        }

        pub fn classify_slots(
            window: &Window,
            params: &ReplayParams,
            period: NonZeroU64,
        ) -> Vec<Slot> {
            let probes = probe_rate(window, params, period);
            (window.floor..=window.top)
                .map(|round| {
                    let is_async = round.is_multiple_of(period.get());
                    let wave_length = if is_async {
                        params.async_wave_length
                    } else {
                        params.sync_wave_length
                    };
                    let decision_round = round + wave_length - 1;
                    if decision_round > window.top {
                        return Slot::Clipped;
                    }
                    let voting_round = if params.merged_certificates {
                        decision_round
                    } else {
                        decision_round - 1
                    };

                    let outcomes = if !is_async
                        && !params.is_canaried(round)
                        && let Some((succeeded, total)) = probes
                    {
                        resolution_law([succeeded, total - succeeded, 0, 0], total)
                    } else {
                        let candidates: Vec<Authority> = if is_async {
                            params.committee.authorities().collect()
                        } else {
                            vec![Authority::new(round % params.committee.len() as u64)]
                        };
                        let total = candidates.len() as u128;
                        let mut counts = [0; 4];
                        for author in candidates {
                            let resolution = classify_candidate(
                                window,
                                params,
                                author,
                                round,
                                voting_round,
                                decision_round,
                            );
                            counts[resolution as usize] += 1;
                        }
                        resolution_law(counts, total)
                    };
                    Slot::Open {
                        wave_length,
                        decision_round,
                        skip_round: voting_round,
                        outcomes,
                    }
                })
                .collect()
        }
    }
}
