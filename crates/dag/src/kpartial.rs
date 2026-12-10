// Copyright (c) Mysten Labs, Inc.
// SPDX-License-Identifier: Apache-2.0

//! The available sub-DAG of the K-partial designs (`lean-dag`, `docs/kpartial-sparse.md` §3
//! and §5): read on the blocks a node holds (`AnchoredIn`, `AvailIn`), with whether it is
//! fetched down to a round (`FetchedIn`). The commit rule links certificates in it; a committed
//! leader outputs it to `D` rounds below (`OutIn`).
//!
//! Every reference lies at least one round below the block, so the window to depth `d` below `y`
//! (`window`) is the set of blocks reachable from `y` at round `y.round − d` or above.

use std::collections::{HashMap, HashSet, VecDeque};

use crate::{
    authority::Authority,
    block::{Block, BlockReference, RoundNumber},
    committee::{Committee, Stake, StakeAggregator},
    data::Data,
    storage::BlockReader,
};

/// The blocks a node holds in the rounds a decision reads, and the blocks they reference there
/// that it does not hold, numbered, with the references between them.
struct Graph {
    reference: Vec<BlockReference>,
    round: Vec<i64>,
    /// Held (genesis counts as held); a block not held has no references followed.
    held: Vec<bool>,
    /// References at the lowest round read or above.
    refs: Vec<Vec<u32>>,
    /// Whether the block references a block below the lowest round read.
    below: Vec<bool>,
    /// Generation stamps of the last search, and the steps it took to each block.
    seen: Vec<u32>,
    steps: Vec<u32>,
    generation: u32,
}

impl Graph {
    fn load(
        block_reader: &BlockReader,
        lowest: u64,
        highest: u64,
    ) -> (Self, HashMap<BlockReference, u32>) {
        let mut index: HashMap<BlockReference, u32> = HashMap::new();
        let mut graph = Graph {
            reference: Vec::new(),
            round: Vec::new(),
            held: Vec::new(),
            refs: Vec::new(),
            below: Vec::new(),
            seen: Vec::new(),
            steps: Vec::new(),
            generation: 0,
        };
        let mut blocks = Vec::new();
        for round in lowest..=highest {
            blocks.extend(block_reader.get_blocks_by_round(round));
        }
        for block in &blocks {
            graph.node(&mut index, *block.reference(), true);
        }
        for block in &blocks {
            let at = index[block.reference()] as usize;
            for include in block.includes() {
                if include.round < lowest {
                    graph.below[at] = true;
                    continue;
                }
                let to = match index.get(include) {
                    Some(&to) => to,
                    None => graph.node(&mut index, *include, include.round == 0),
                };
                graph.refs[at].push(to);
            }
        }
        (graph, index)
    }

    fn node(
        &mut self,
        index: &mut HashMap<BlockReference, u32>,
        reference: BlockReference,
        held: bool,
    ) -> u32 {
        let at = self.reference.len() as u32;
        index.insert(reference, at);
        self.reference.push(reference);
        self.round.push(reference.round as i64);
        self.held.push(held);
        self.refs.push(Vec::new());
        self.below.push(false);
        self.seen.push(0);
        self.steps.push(0);
        at
    }

    /// The blocks reachable from `from` through references at round `lo` or above, with the
    /// least number of steps to each. Blocks not held are reached but not followed.
    fn reach(&mut self, from: u32, lo: i64) -> Vec<(u32, u32)> {
        self.generation += 1;
        let generation = self.generation;
        let mut out = vec![(from, 0)];
        self.seen[from as usize] = generation;
        let mut next = 0;
        while next < out.len() {
            let (block, step) = out[next];
            next += 1;
            if !self.held[block as usize] {
                continue;
            }
            for i in 0..self.refs[block as usize].len() {
                let to = self.refs[block as usize][i];
                if self.round[to as usize] >= lo && self.seen[to as usize] != generation {
                    self.seen[to as usize] = generation;
                    self.steps[to as usize] = step + 1;
                    out.push((to, step + 1));
                }
            }
        }
        out
    }
}

/// The depth to which each held block's window is held, exact up to its height above `lowest`,
/// from the bottom up; `None` for a block not held.
fn held_depths(graph: &Graph, lowest: i64) -> Vec<Option<i64>> {
    const ALL: i64 = i64::MAX / 4;
    let nodes = graph.reference.len();
    let mut held_to: Vec<Option<i64>> = vec![None; nodes];
    let mut order: Vec<u32> = (0..nodes as u32).collect();
    order.sort_by_key(|&b| graph.round[b as usize]);
    for &b in &order {
        let b = b as usize;
        if !graph.held[b] {
            continue;
        }
        let mut to = if graph.below[b] {
            graph.round[b] - lowest
        } else {
            ALL
        };
        for &r in &graph.refs[b] {
            let down = graph.round[b] - graph.round[r as usize];
            let via = match held_to[r as usize] {
                Some(t) => down.saturating_add(t),
                None => down - 1,
            };
            to = to.min(via);
        }
        held_to[b] = Some(to.min(ALL));
    }
    held_to
}

/// The available sub-DAG below `anchor` read on the blocks held (`AvailIn`), at and above
/// round `rho`, if it is fetched down to `rho` (`FetchedIn`); `None` otherwise.
///
/// Anchor points: the anchor, bringing its window to depth `depth`; and a block `x` that
/// blocks of the sub-DAG from `validity` distinct authors each reach within the window to
/// depth `i ≤ depth` of a reference `m` one round below them, the interior of that window
/// lying in the window an anchor point brings; `x` brings its window to depth `depth − i`.
/// Only blocks above `rho` reach anchor points that matter: an anchor point lies below the
/// blocks that reach it and brings a window below it. An interior lies in the window of an
/// anchor point when it lies, held, at or above the lowest floor of a window that holds
/// `m`: the interior is reachable from `m`, and so from that anchor point.
pub fn available(
    block_reader: &BlockReader,
    committee: &Committee,
    anchor: &Data<Block>,
    rho: RoundNumber,
    depth: u64,
    validity: Stake,
) -> Option<HashSet<BlockReference>> {
    // A window that reaches genesis is the whole causal history, and every anchor point lies
    // in it, so the sub-DAG is the history below the anchor. K-partial admission at such a depth
    // admits a block only after its references (`BlockManager`), so an admitted anchor's
    // history is held: fetched, at every round.
    if depth >= anchor.round() {
        let mut seen = HashSet::from([*anchor.reference()]);
        let mut queue = VecDeque::from([anchor.clone()]);
        while let Some(block) = queue.pop_front() {
            for reference in block.includes() {
                if reference.round >= rho && seen.insert(*reference) {
                    queue.push_back(block_reader.get_block(*reference)?);
                }
            }
        }
        return Some(seen);
    }
    let k = depth as i64;
    let rho = rho as i64;
    // Every anchor point is reachable from the anchor and lies, with the window it brings, at
    // or above `rho − K`; so when `rho` is within K rounds of the anchor and the anchor's window
    // down to `rho − K` is held, every anchor point's window is held (fetched), and the sub-DAG
    // at and above `rho` is what the anchor reaches there, its window to depth K included.
    let span = anchor.round() as i64 - rho;
    if span <= k {
        let lowest = (rho - k).max(0);
        let (mut graph, index) = Graph::load(block_reader, lowest as u64, anchor.round());
        let held_to = held_depths(&graph, lowest);
        let anchor_at = index[anchor.reference()];
        if held_to[anchor_at as usize].is_some_and(|to| to >= k + span) {
            return Some(
                graph
                    .reach(anchor_at, rho)
                    .into_iter()
                    .map(|(b, _)| graph.reference[b as usize])
                    .collect(),
            );
        }
    }
    // Every window read lies at or above `rho − 2K`.
    let lowest = (rho - 2 * k).max(0);
    let (mut graph, index) = Graph::load(block_reader, lowest as u64, anchor.round());
    let nodes = graph.reference.len();
    let held_to = held_depths(&graph, lowest);
    let window_held = |x: u32, d: i64| held_to[x as usize].is_some_and(|to| to >= d);

    let anchor_at = index[anchor.reference()];
    if !window_held(anchor_at, k) {
        return None;
    }
    let mut points: Vec<i64> = vec![-1; nodes];
    points[anchor_at as usize] = k;
    let mut point_list: Vec<u32> = vec![anchor_at];
    // The reach of each block from which authors reach, by the round it is followed to.
    let mut reaches: HashMap<(u32, i64), Vec<(u32, u32)>> = HashMap::new();
    const UNSET: i64 = i64::MAX;
    let mut floor: Vec<i64> = vec![UNSET; nodes];
    let mut through: Vec<u128> = vec![0; nodes];
    let mut reached: Vec<Vec<(i64, i64, u128)>> = vec![Vec::new(); nodes];
    let stake_of = |authors: u128| -> bool {
        let mut stake = StakeAggregator::new(validity);
        (0..committee.len())
            .any(|i| authors & (1u128 << i) != 0 && stake.add(Authority::from(i), committee))
    };
    loop {
        // The sub-DAG at and above `rho`, with the lowest floor of a window holding each
        // block.
        floor.iter_mut().for_each(|f| *f = UNSET);
        let mut in_avail: Vec<u32> = Vec::new();
        for &point in &point_list {
            let p = point as usize;
            if graph.round[p] < rho {
                continue;
            }
            let lo = graph.round[p] - points[p];
            for (b, _) in graph.reach(point, lo.max(rho)) {
                let f = &mut floor[b as usize];
                if *f == UNSET {
                    in_avail.push(b);
                }
                *f = (*f).min(lo);
            }
        }
        // The authors (as a bit set) of the blocks above `rho` that reference each block one
        // round below them: they reach through it.
        let mut referenced: Vec<u32> = Vec::new();
        for &z in &in_avail {
            let z = z as usize;
            if graph.round[z] <= rho || !graph.held[z] {
                continue;
            }
            let author = graph.reference[z].authority.index();
            for i in 0..graph.refs[z].len() {
                let m = graph.refs[z][i] as usize;
                if graph.round[m] + 1 == graph.round[z] {
                    if through[m] == 0 {
                        referenced.push(m as u32);
                    }
                    through[m] |= 1u128 << author;
                }
            }
        }
        // For each block reached, the depths from which a set of authors reaches it.
        let mut targets: Vec<u32> = Vec::new();
        for &m in &referenced {
            let authors = std::mem::take(&mut through[m as usize]);
            let mr = graph.round[m as usize];
            let (lo_m, deepest) = match floor[m as usize] {
                UNSET => (mr + 1, 0),
                lo => (lo, (mr - lo + 1).min(k)),
            };
            let bottom = (mr - deepest).max(lowest);
            let steps = match reaches.get(&(m, bottom)) {
                Some(steps) => steps.clone(),
                None => {
                    let steps = graph.reach(m, bottom);
                    reaches.insert((m, bottom), steps.clone());
                    steps
                }
            };
            // The deepest interior within the window: below a block not held, or one below the
            // floor, that the interior holds.
            let mut i_max = deepest;
            for &(b, step) in &steps {
                let b = b as usize;
                let bad = !graph.held[b] || graph.round[b] < lo_m;
                if bad {
                    let enters = (step as i64 + 1).max(mr - graph.round[b]);
                    i_max = i_max.min(enters - 1);
                }
            }
            for &(x, _) in &steps {
                let least = mr - graph.round[x as usize];
                if least <= i_max {
                    if reached[x as usize].is_empty() {
                        targets.push(x);
                    }
                    reached[x as usize].push((least, i_max, authors));
                }
            }
        }
        let mut changed = false;
        let mut fetched = true;
        for &x in &targets {
            let intervals = std::mem::take(&mut reached[x as usize]);
            if !fetched {
                continue;
            }
            let mut starts: Vec<i64> = intervals.iter().map(|&(lo, _, _)| lo).collect();
            starts.sort_unstable();
            starts.dedup();
            let least = starts.into_iter().find(|&i| {
                let authors = intervals
                    .iter()
                    .filter(|&&(lo, hi, _)| lo <= i && i <= hi)
                    .fold(0u128, |all, &(_, _, a)| all | a);
                stake_of(authors)
            });
            let Some(i) = least else {
                continue;
            };
            let brings = k - i;
            if points[x as usize] >= brings {
                continue;
            }
            // Reached from blocks above `rho`: fetched only if its window is held.
            if !window_held(x, brings) {
                fetched = false;
                continue;
            }
            if points[x as usize] < 0 {
                point_list.push(x);
            }
            points[x as usize] = brings;
            changed |= graph.round[x as usize] >= rho;
        }
        if !fetched {
            return None;
        }
        if !changed {
            return Some(
                in_avail
                    .into_iter()
                    .filter(|&b| graph.round[b as usize] >= rho)
                    .map(|b| graph.reference[b as usize])
                    .collect(),
            );
        }
    }
}
