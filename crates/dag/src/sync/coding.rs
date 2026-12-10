// Copyright (c) Mysten Labs, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Coded symbols (sparse K-partial plan, P7): random linear combinations over GF(2) of the
//! fragments of the blocks a node holds whole in a span of rounds, which let a receiver missing
//! a few fragments of those rounds decode them without a pull.
//!
//! A symbol names the slots `(author, round)` it covers by their bitmap ([`window::encode_rows`],
//! one row per round from `top` down, mostly ones), and carries a seed. Fragment `i` of the block
//! at a slot is in the symbol when a keyed hash of the seed, the slot and `i` says so (density
//! ½). The hash multiplies, so the coefficient vectors are not confined to a small subspace as a
//! generator linear over GF(2) would confine them. The payload is the XOR of the fragments in
//! the symbol, each zero-padded to [`FRAGMENT_BYTES`].
//!
//! The symbol also carries the fragment count of each block it covers, so that a receiver can
//! place the fragments of a block it does not hold yet. A receiver resolves each slot by the block
//! it holds there: whole, in part, or none yet. Its unknowns are the fragments of the symbol it
//! does not hold: those missing from the blocks held in part, and those of the blocks not held
//! yet (which become known when they arrive). Elimination over the symbols that reach a block
//! held in part gives the fragments determined, which go to reassembly, and the block put together
//! is verified against its reference as any other. A slot with twins held, or whose count differs
//! from the block held there (a twin of the sender's), leaves the symbol unused; a twin of equal
//! count decodes garbage, and the block fails verification.
//!
//! In the simulator the payload may be virtual ([`Payload::Virtual`]): the symbol carries the
//! blocks it covers, and a fragment determined is read from them. The linear algebra is the same;
//! only the XOR of bytes is skipped, which the simulator does not need.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    sync::Arc,
};

use minibytes::Bytes;
use rustc_hash::{FxHashMap, FxHashSet};
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::{
    authority::Authority,
    block::{Block, BlockReference, RoundNumber},
    data::Data,
    sync::fragments::{self, FRAGMENT_BYTES, Fragment, Reassembly},
    window,
};

/// A slot of the DAG: an author and a round.
pub type Slot = (Authority, RoundNumber);

/// The bytes of a symbol on the wire besides its slots, counts and payload: the top round, the
/// seed, and the lengths of the slots, the counts and the payload (8 B each).
pub const SYMBOL_HEADER: usize = 40;

/// The most fragments a symbol may say a block has.
const MAX_FRAGMENTS: u64 = 4096;

/// Most symbols a decoder keeps.
const MAX_SYMBOLS: usize = 4096;

/// Whether fragment `index` of the block at `slot` is in the symbol of `seed`.
pub fn included(seed: u64, slot: Slot, index: u16) -> bool {
    let mut h = splitmix(seed);
    h = splitmix(h ^ slot.0.index() as u64);
    h = splitmix(h ^ slot.1);
    h = splitmix(h ^ index as u64);
    h & 1 == 1
}

fn splitmix(x: u64) -> u64 {
    let mut z = x.wrapping_add(0x9e37_79b9_7f4a_7c15);
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

/// The fragment `index` of `block`, zero-padded to [`FRAGMENT_BYTES`], XORed into `into`.
fn xor_fragment(into: &mut [u8], block: &Data<Block>, index: u16) {
    let bytes = block.serialized_bytes();
    let start = index as usize * FRAGMENT_BYTES;
    let end = (start + FRAGMENT_BYTES).min(bytes.len());
    for (a, b) in into.iter_mut().zip(&bytes[start.min(end)..end]) {
        *a ^= b;
    }
}

/// The payload of a symbol.
#[derive(Clone)]
pub enum Payload {
    /// The XOR of the fragments in the symbol.
    Bytes(Bytes),
    /// The blocks the symbol covers, from which the XOR is computed when needed (simulator).
    Virtual(Arc<Vec<Data<Block>>>),
}

/// A coded symbol.
#[derive(Clone)]
pub struct Symbol {
    /// The highest round the symbol covers; its slot rows run from it down.
    pub top: RoundNumber,
    /// The slots it covers, encoded rows of `n` bits, row `i` for round `top - i`.
    pub slots: Vec<u8>,
    /// The fragment count of the block at each slot covered, in the order of
    /// [`Symbol::slot_list`], as varints.
    pub counts: Vec<u8>,
    pub seed: u64,
    pub payload: Payload,
}

impl std::fmt::Debug for Symbol {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Symbol(top {}, seed {:x})", self.top, self.seed)
    }
}

impl Symbol {
    /// The slots the symbol covers with the fragment count of the block at each, for a committee
    /// of `n`; `None` if malformed.
    pub fn covered(&self, n: usize) -> Option<Vec<(Slot, u16)>> {
        let slots = self.slot_list(n)?;
        let mut rest = self.counts.as_slice();
        let mut out = Vec::with_capacity(slots.len());
        for slot in slots {
            let count = window::read_varint(&mut rest)?;
            if count == 0 || count > MAX_FRAGMENTS {
                return None;
            }
            out.push((slot, count as u16));
        }
        rest.is_empty().then_some(out)
    }

    /// The slots the symbol covers, for a committee of `n`; `None` if malformed.
    pub fn slot_list(&self, n: usize) -> Option<Vec<Slot>> {
        let rows = window::decode_rows(n, &self.slots)?;
        let mut slots = Vec::new();
        for (i, row) in rows.iter().enumerate() {
            let round = self.top.checked_sub(i as u64)?;
            for (author, bit) in row.iter().enumerate() {
                if *bit {
                    slots.push((Authority::from(author), round));
                }
            }
        }
        Some(slots)
    }

    /// The payload's bytes; a virtual payload is computed from its blocks.
    pub fn data(&self) -> Bytes {
        match &self.payload {
            Payload::Bytes(bytes) => bytes.clone(),
            Payload::Virtual(blocks) => Bytes::from(xor_of(self.seed, blocks)),
        }
    }

    /// The bytes of the symbol on the wire.
    pub fn wire_bytes(&self) -> usize {
        SYMBOL_HEADER + self.slots.len() + self.counts.len() + FRAGMENT_BYTES
    }
}

/// The XOR of the fragments of `blocks` in the symbol of `seed`.
fn xor_of(seed: u64, blocks: &[Data<Block>]) -> Vec<u8> {
    let mut data = vec![0u8; FRAGMENT_BYTES];
    for block in blocks {
        let slot = (block.author(), block.round());
        for index in 0..fragments::count(block.serialized_bytes().len()) {
            if included(seed, slot, index) {
                xor_fragment(&mut data, block, index);
            }
        }
    }
    data
}

#[derive(Serialize, Deserialize)]
struct Wire {
    top: RoundNumber,
    slots: Vec<u8>,
    counts: Vec<u8>,
    seed: u64,
    data: Bytes,
}

impl Serialize for Symbol {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        Wire {
            top: self.top,
            slots: self.slots.clone(),
            counts: self.counts.clone(),
            seed: self.seed,
            data: self.data(),
        }
        .serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for Symbol {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let wire = Wire::deserialize(deserializer)?;
        Ok(Self {
            top: wire.top,
            slots: wire.slots,
            counts: wire.counts,
            seed: wire.seed,
            payload: Payload::Bytes(wire.data),
        })
    }
}

/// The blocks of rounds `lowest ..= top` among `blocks`, one per slot (of twins, the least
/// reference), their slots as symbol rows for a committee of `n`, and their fragment counts.
pub fn cover(
    blocks: &[Data<Block>],
    top: RoundNumber,
    lowest: RoundNumber,
    n: usize,
) -> (Vec<Data<Block>>, Vec<u8>, Vec<u8>) {
    let mut chosen: HashMap<Slot, Data<Block>> = HashMap::new();
    for block in blocks {
        if block.round() < lowest || block.round() > top || block.author().index() >= n {
            continue;
        }
        let slot = (block.author(), block.round());
        match chosen.get(&slot) {
            Some(held) if held.reference() <= block.reference() => {}
            _ => {
                chosen.insert(slot, block.clone());
            }
        }
    }
    let mut rows = vec![vec![false; n]; (top - lowest + 1) as usize];
    for (author, round) in chosen.keys() {
        rows[(top - round) as usize][author.index()] = true;
    }
    // The counts in the order the slots decode: by round from the top, then by author.
    let mut counts = Vec::new();
    for (i, row) in rows.iter().enumerate() {
        for (author, bit) in row.iter().enumerate() {
            if *bit {
                let block = &chosen[&(Authority::from(author), top - i as u64)];
                window::varint(
                    &mut counts,
                    fragments::count(block.serialized_bytes().len()) as u64,
                );
            }
        }
    }
    let mut covered: Vec<_> = chosen.into_values().collect();
    covered.sort_by_key(|block| *block.reference());
    (covered, window::encode_rows(&rows), counts)
}

/// Symbols of `seeds` over `covered` with slot rows `slots` and fragment counts `counts`
/// ([`cover`]), with real payloads or virtual ones.
pub fn encode(
    covered: &Arc<Vec<Data<Block>>>,
    slots: &[u8],
    counts: &[u8],
    top: RoundNumber,
    seeds: impl IntoIterator<Item = u64>,
    real: bool,
) -> Vec<Symbol> {
    seeds
        .into_iter()
        .map(|seed| Symbol {
            top,
            slots: slots.to_vec(),
            counts: counts.to_vec(),
            seed,
            payload: if real {
                Payload::Bytes(Bytes::from(xor_of(seed, covered)))
            } else {
                Payload::Virtual(covered.clone())
            },
        })
        .collect()
}

/// The number of fragments of `blocks`.
pub fn fragment_count(blocks: &[Data<Block>]) -> usize {
    blocks
        .iter()
        .map(|block| fragments::count(block.serialized_bytes().len()) as usize)
        .sum()
}

/// The 99.9th percentile of a Poisson variable of mean `mean`.
pub fn poisson_q999(mean: f64) -> u64 {
    if mean <= 0.0 {
        return 0;
    }
    let (mut k, mut p) = (0u64, (-mean).exp());
    let mut cumulative = p;
    while cumulative < 0.999 && k < 100_000 {
        k += 1;
        p *= mean / k as f64;
        cumulative += p;
    }
    k
}

struct Stored {
    slots: Vec<(Slot, u16)>,
    seed: u64,
    payload: Payload,
    from: Authority,
}

/// A block held in part: its reference, length and the fragments held.
type HeldPart<'a> = (BlockReference, u32, &'a [Option<Bytes>]);

/// An unknown fragment: its slot, the reference and length of the block held in part there
/// (none if no block is held there yet), and its index.
type Column = (Slot, Option<(BlockReference, u32)>, u16);

/// What a node holds at a slot, for decoding.
enum Held<'a> {
    Whole(&'a Data<Block>),
    Part(BlockReference, u32, &'a [Option<Bytes>]),
    /// No block yet.
    None,
}

/// The symbols a node received and the blocks it holds whole in recent rounds, for decoding.
pub struct Decoder {
    n: usize,
    /// The symbols held, by an identifier given in the order they came.
    symbols: FxHashMap<usize, Stored>,
    next: usize,
    /// The identifiers of the symbols held, by their top round.
    by_top: BTreeMap<RoundNumber, Vec<usize>>,
    /// For each slot, the identifiers of the symbols covering it, in the order they came.
    by_slot: FxHashMap<Slot, Vec<usize>>,
    /// The blocks held whole, by round and then author.
    whole: BTreeMap<(RoundNumber, Authority), Vec<Data<Block>>>,
    /// The slots symbols cover at which no block is noted or found stored.
    absent: BTreeSet<Slot>,
    /// Fragments decoded, counted.
    pub decoded: u64,
}

impl Decoder {
    pub fn new(n: usize) -> Self {
        Self {
            n,
            symbols: FxHashMap::default(),
            next: 0,
            by_top: BTreeMap::new(),
            by_slot: FxHashMap::default(),
            whole: BTreeMap::new(),
            absent: BTreeSet::new(),
            decoded: 0,
        }
    }

    /// `block` is held whole.
    pub fn note_whole(&mut self, block: &Data<Block>) {
        let held = self
            .whole
            .entry((block.round(), block.author()))
            .or_default();
        if !held.iter().any(|b| b.reference() == block.reference()) {
            held.push(block.clone());
        }
        self.absent.remove(&(block.author(), block.round()));
    }

    /// Whether symbols held cover `slot`.
    pub fn covers(&self, slot: &Slot) -> bool {
        self.by_slot.contains_key(slot)
    }

    /// Whether the block of `reference` is noted as held whole.
    pub fn holds(&self, reference: &BlockReference) -> bool {
        self.whole
            .get(&(reference.round, reference.authority))
            .is_some_and(|held| held.iter().any(|b| b.reference() == reference))
    }

    /// The blocks held whole at rounds `from..=to`, by reference.
    pub fn whole_between(&self, from: RoundNumber, to: RoundNumber) -> Vec<Data<Block>> {
        let mut out = Vec::new();
        for ((round, _), blocks) in self.whole.range((from, Authority::default())..) {
            if *round > to {
                break;
            }
            let start = out.len();
            out.extend(blocks.iter().cloned());
            out[start..].sort_unstable_by_key(|block: &Data<Block>| block.reference().digest);
        }
        out
    }

    /// Keep `symbol`, sent by `from`; false if it is malformed.
    pub fn add(&mut self, symbol: Symbol, from: Authority) -> bool {
        let Some(slots) = symbol.covered(self.n) else {
            return false;
        };
        if let Payload::Bytes(bytes) = &symbol.payload
            && bytes.len() != FRAGMENT_BYTES
        {
            return false;
        }
        if self.symbols.len() >= MAX_SYMBOLS {
            let lowest = self.by_top.keys().next().copied().unwrap_or(0);
            self.prune_below(lowest + 1);
        }
        let index = self.next;
        self.next += 1;
        self.by_top.entry(symbol.top).or_default().push(index);
        for (slot, _) in &slots {
            self.by_slot.entry(*slot).or_default().push(index);
            if !self.whole.contains_key(&(slot.1, slot.0)) {
                self.absent.insert(*slot);
            }
        }
        self.symbols.insert(index, Stored {
            slots,
            seed: symbol.seed,
            payload: symbol.payload,
            from,
        });
        true
    }

    /// Forget the symbols and blocks below `round`.
    pub fn prune_below(&mut self, round: RoundNumber) {
        while let Some(entry) = self.whole.first_entry()
            && entry.key().0 < round
        {
            entry.remove();
        }
        self.absent.retain(|(_, r)| *r >= round);
        while let Some(entry) = self.by_top.first_entry()
            && *entry.key() < round
        {
            let index = entry.remove();
            self.forget(index);
        }
    }

    /// Forget the symbols of `indices`.
    fn forget(&mut self, indices: Vec<usize>) {
        for index in indices {
            let Some(symbol) = self.symbols.remove(&index) else {
                continue;
            };
            for (slot, _) in &symbol.slots {
                if let Some(indices) = self.by_slot.get_mut(slot) {
                    indices.retain(|i| *i != index);
                    if indices.is_empty() {
                        self.by_slot.remove(slot);
                    }
                }
            }
        }
    }

    pub fn len(&self) -> usize {
        self.symbols.len()
    }

    pub fn is_empty(&self) -> bool {
        self.symbols.is_empty()
    }

    /// The fragments the symbols determine of the blocks `reassembly` holds in part, and of the
    /// blocks below round `overdue` at slots the node holds nothing of, with the sender of a
    /// symbol that determined each. `stored` gives the blocks the node holds whole at a slot
    /// besides those noted ([`Self::note_whole`]): its own and those admitted.
    pub fn solve(
        &mut self,
        reassembly: &Reassembly,
        stored: impl Fn(Slot) -> Vec<Data<Block>>,
        overdue: RoundNumber,
    ) -> Vec<(Fragment, Authority)> {
        // The blocks held in part, by slot; a slot with two is ambiguous.
        let mut parts: BTreeMap<Slot, Option<HeldPart<'_>>> = BTreeMap::new();
        for (reference, _) in reassembly.partials() {
            let Some((len, held)) = reassembly.held(&reference) else {
                continue;
            };
            // Fragments that came after the whole block: it is not missing anything.
            let slot = (reference.authority, reference.round);
            if self.holds(&reference) || stored(slot).iter().any(|b| *b.reference() == reference) {
                continue;
            }
            parts
                .entry((reference.authority, reference.round))
                .and_modify(|entry| *entry = None)
                .or_insert(Some((reference, len, held)));
        }
        // Slots below `overdue` the symbols cover and the node holds nothing of: a block lost
        // whole (one of a single packet, say) leaves no part to complete.
        let mut absent = Vec::new();
        let mut found_stored = Vec::new();
        for slot in self.absent.iter().filter(|slot| slot.1 < overdue) {
            if !stored(*slot).is_empty() {
                found_stored.push(*slot);
            } else if !parts.contains_key(slot) {
                absent.push(*slot);
            }
        }
        for slot in found_stored {
            self.absent.remove(&slot);
        }
        if parts.is_empty() && absent.is_empty() {
            return Vec::new();
        }
        let targets: Vec<Slot> = parts.keys().chain(&absent).copied().collect();
        // The blocks held whole at the slots the relevant symbols cover, noted or stored.
        let mut whole: FxHashMap<Slot, Vec<Data<Block>>> = FxHashMap::default();
        for &s in targets
            .iter()
            .flat_map(|slot| self.by_slot.get(slot).into_iter().flatten())
        {
            for (slot, _) in &self.symbols[&s].slots {
                whole.entry(*slot).or_insert_with(|| {
                    let mut blocks = self.whole.get(&(slot.1, slot.0)).cloned().unwrap_or_default();
                    for block in stored(*slot) {
                        if !blocks.iter().any(|b| b.reference() == block.reference()) {
                            blocks.push(block);
                        }
                    }
                    blocks
                });
            }
        }
        let held_at = |slot: &Slot| -> Option<Held<'_>> {
            match parts.get(slot) {
                Some(Some((reference, len, held))) => {
                    if whole.get(slot).is_some_and(|w| !w.is_empty()) {
                        return None;
                    }
                    Some(Held::Part(*reference, *len, held))
                }
                Some(None) => None,
                None => match whole.get(slot).map(Vec::as_slice) {
                    Some([block]) => Some(Held::Whole(block)),
                    None | Some([]) => Some(Held::None),
                    _ => None,
                },
            }
        };
        // The symbols reaching a target, usable when every slot resolves.
        let mut relevant: Vec<usize> = targets
            .iter()
            .flat_map(|slot| self.by_slot.get(slot).into_iter().flatten().copied())
            .collect::<FxHashSet<_>>()
            .into_iter()
            .collect();
        relevant.sort();
        // The unknowns: fragments by slot and index, of a block held in part (with its
        // reference and length) or of none held yet.
        let mut columns: Vec<Column> = Vec::new();
        let mut column_of: FxHashMap<(Slot, u16), usize> = FxHashMap::default();
        let mut rows: Vec<(Vec<usize>, usize)> = Vec::new();
        'symbols: for &s in &relevant {
            let symbol = &self.symbols[&s];
            let mut unknown = Vec::new();
            for &(slot, count) in &symbol.slots {
                let (block, missing): (Option<(BlockReference, u32)>, Vec<u16>) =
                    match held_at(&slot) {
                        None => continue 'symbols,
                        Some(Held::Whole(block)) => {
                            if fragments::count(block.serialized_bytes().len()) != count {
                                continue 'symbols;
                            }
                            continue;
                        }
                        Some(Held::Part(reference, len, held)) => {
                            if held.len() != count as usize {
                                continue 'symbols;
                            }
                            let missing =
                                (0..count).filter(|i| held[*i as usize].is_none()).collect();
                            (Some((reference, len)), missing)
                        }
                        Some(Held::None) => (None, (0..count).collect()),
                    };
                for index in missing {
                    if included(symbol.seed, slot, index) {
                        let column = *column_of.entry((slot, index)).or_insert_with(|| {
                            columns.push((slot, block, index));
                            columns.len() - 1
                        });
                        unknown.push(column);
                    }
                }
            }
            if !unknown.is_empty() {
                rows.push((unknown, s));
            }
        }
        if rows.is_empty() {
            return Vec::new();
        }
        let width = columns.len().div_ceil(64);
        let used = rows.len();
        let mut basis: Vec<(Vec<u64>, Vec<u64>)> = Vec::new();
        let mut pivots: Vec<usize> = Vec::new();
        for (i, (unknown, _)) in rows.iter().enumerate() {
            let mut coefficients = vec![0u64; width];
            for column in unknown {
                coefficients[column / 64] ^= 1 << (column % 64);
            }
            let mut combination = vec![0u64; used.div_ceil(64)];
            combination[i / 64] |= 1 << (i % 64);
            for (row, &pivot) in basis.iter().zip(&pivots) {
                if coefficients[pivot / 64] >> (pivot % 64) & 1 == 1 {
                    xor(&mut coefficients, &row.0);
                    xor(&mut combination, &row.1);
                }
            }
            let Some(pivot) = lowest_bit(&coefficients) else {
                continue;
            };
            for (row, row_combination) in basis.iter_mut() {
                if row[pivot / 64] >> (pivot % 64) & 1 == 1 {
                    xor(row, &coefficients);
                    xor(row_combination, &combination);
                }
            }
            basis.push((coefficients, combination));
            pivots.push(pivot);
        }
        let mut out = Vec::new();
        // The fragments determined at slots held nothing of, by slot: index, bytes, sender.
        let mut found: BTreeMap<Slot, Vec<(u16, Vec<u8>, Authority)>> = BTreeMap::new();
        for ((coefficients, combination), &pivot) in basis.iter().zip(&pivots) {
            if coefficients.iter().map(|w| w.count_ones()).sum::<u32>() != 1 {
                continue;
            }
            let (slot, block, index) = columns[pivot];
            let combined: Vec<usize> = (0..used)
                .filter(|i| combination[i / 64] >> (i % 64) & 1 == 1)
                .map(|i| rows[i].1)
                .collect();
            let reference = block.map(|(reference, _)| reference);
            let Some(data) = self.fragment(&combined, slot, reference, index, &held_at) else {
                continue;
            };
            let Some((reference, len)) = block else {
                if !absent.contains(&slot) {
                    continue;
                }
                found
                    .entry(slot)
                    .or_default()
                    .push((index, data, self.symbols[&combined[0]].from));
                continue;
            };
            let bytes = Bytes::from(data[..fragments::fragment_len(len, index)].to_vec());
            out.push((
                Fragment {
                    reference,
                    index,
                    count: fragments::count(len as usize),
                    len,
                    bytes,
                },
                self.symbols[&combined[0]].from,
            ));
        }
        // A slot held nothing of whose every fragment is determined: the block, from its bytes
        // (zero padded at the end, which deserializing ignores), cut into its fragments.
        for (slot, mut parts) in found {
            parts.sort_by_key(|(index, ..)| *index);
            let count = self.by_slot.get(&slot).and_then(|symbols| {
                symbols.iter().find_map(|&s| {
                    self.symbols[&s]
                        .slots
                        .iter()
                        .find(|(other, _)| *other == slot)
                        .map(|(_, count)| *count)
                })
            });
            if count != Some(parts.len() as u16)
                || parts
                    .iter()
                    .enumerate()
                    .any(|(i, (index, ..))| *index as usize != i)
            {
                continue;
            }
            let bytes: Vec<u8> = parts.iter().flat_map(|(_, data, _)| data.clone()).collect();
            let Ok(block) = bincode::deserialize::<Block>(&bytes) else {
                continue;
            };
            let block = Data::new(block);
            if (block.author(), block.round()) != slot
                || fragments::count(block.serialized_bytes().len()) != parts.len() as u16
            {
                continue;
            }
            let from = parts[0].2;
            out.extend(
                fragments::split(&block, |_| true)
                    .into_iter()
                    .map(|f| (f, from)),
            );
        }
        self.decoded += out.len() as u64;
        out
    }

    /// The fragment `index` at `slot` (of `reference`, if known) that the symbols `combined`
    /// determine: the XOR of their payloads and of the fragments held that they include. From a
    /// virtual payload, the fragment of the block covered.
    fn fragment<'a>(
        &self,
        combined: &[usize],
        slot: Slot,
        reference: Option<BlockReference>,
        index: u16,
        held_at: &impl Fn(&Slot) -> Option<Held<'a>>,
    ) -> Option<Vec<u8>> {
        if let Payload::Virtual(_) = &self.symbols[&combined[0]].payload {
            // Any symbol of the combination may be the one that covers the block.
            let block = combined
                .iter()
                .find_map(|&s| match &self.symbols[&s].payload {
                    Payload::Virtual(blocks) => blocks.iter().find(|b| {
                        (b.author(), b.round()) == slot
                            && reference.is_none_or(|reference| *b.reference() == reference)
                    }),
                    Payload::Bytes(_) => None,
                })?;
            let mut data = vec![0u8; FRAGMENT_BYTES];
            xor_fragment(&mut data, block, index);
            return Some(data);
        }
        let mut data = vec![0u8; FRAGMENT_BYTES];
        for &s in combined {
            let symbol = &self.symbols[&s];
            let Payload::Bytes(bytes) = &symbol.payload else {
                return None;
            };
            for (a, b) in data.iter_mut().zip(bytes.iter()) {
                *a ^= b;
            }
            for (slot, _) in &symbol.slots {
                match held_at(slot)? {
                    Held::None => {}
                    Held::Whole(block) => {
                        for i in 0..fragments::count(block.serialized_bytes().len()) {
                            if included(symbol.seed, *slot, i) {
                                xor_fragment(&mut data, block, i);
                            }
                        }
                    }
                    Held::Part(_, _, held) => {
                        for (i, part) in held.iter().enumerate() {
                            if let Some(part) = part
                                && included(symbol.seed, *slot, i as u16)
                            {
                                for (a, b) in data.iter_mut().zip(part.iter()) {
                                    *a ^= b;
                                }
                            }
                        }
                    }
                }
            }
        }
        Some(data)
    }
}

fn xor(into: &mut [u64], other: &[u64]) {
    for (a, b) in into.iter_mut().zip(other) {
        *a ^= b;
    }
}

fn lowest_bit(words: &[u64]) -> Option<usize> {
    words
        .iter()
        .enumerate()
        .find(|(_, w)| **w != 0)
        .map(|(i, w)| i * 64 + w.trailing_zeros() as usize)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sync::fragments::{Inserted, split};

    /// A test block of about `bytes` serialized bytes, made large by its references.
    fn block(author: u64, round: RoundNumber, bytes: usize) -> Data<Block> {
        let includes = (0..bytes as u64 / 48)
            .map(|i| BlockReference::new_test(i % 50, round - 1))
            .collect();
        Data::new(Block::new_for_test(Authority::new(author), round, includes))
    }

    fn decodes(real: bool) {
        let n = 10;
        let blocks: Vec<_> = (0..n as u64)
            .flat_map(|a| [block(a, 4, 3000 + 500 * a as usize), block(a, 5, 4000)])
            .collect();
        let (covered, slots, counts) = cover(&blocks, 5, 4, n);
        assert_eq!(covered.len(), 2 * n);
        let covered = Arc::new(covered);
        // The receiver holds every block whole but two, of which it lacks one fragment each.
        let (missing_a, missing_b) = (&covered[3], &covered[12]);
        let mut decoder = Decoder::new(n);
        let mut reassembly = Reassembly::default();
        for b in covered.iter() {
            if b.reference() == missing_a.reference() || b.reference() == missing_b.reference() {
                for fragment in split(b, |i| i != 1) {
                    assert!(matches!(
                        reassembly.insert(fragment, Authority::new(9)),
                        Inserted::Partial
                    ));
                }
            } else {
                decoder.note_whole(b);
            }
        }
        assert!(
            decoder.solve(&reassembly, |_| Vec::new(), 0).is_empty(),
            "no symbols yet"
        );
        for symbol in encode(&covered, &slots, &counts, 5, 0..8u64, real) {
            assert!(decoder.add(symbol, Authority::new(2)));
        }
        let decoded = decoder.solve(&reassembly, |_| Vec::new(), 0);
        assert_eq!(decoded.len(), 2, "two unknowns, eight symbols");
        for (fragment, from) in decoded {
            assert_eq!(from, Authority::new(2));
            let source = covered
                .iter()
                .find(|b| *b.reference() == fragment.reference)
                .unwrap();
            assert_eq!(fragment.index, 1);
            let expected = &split(source, |i| i == 1)[0];
            assert_eq!(fragment.bytes.as_ref(), expected.bytes.as_ref());
            let Inserted::Complete(block) = reassembly.insert(fragment, from) else {
                panic!("the block is complete");
            };
            assert_eq!(block.serialized_bytes(), source.serialized_bytes());
        }
    }

    #[test]
    fn symbols_decode_the_missing_fragments_from_real_payloads() {
        decodes(true);
    }

    #[test]
    fn symbols_decode_the_missing_fragments_from_virtual_payloads() {
        decodes(false);
    }

    fn decodes_a_block_held_nothing_of(real: bool, len: usize) {
        let n = 6;
        let blocks: Vec<_> = (0..n as u64).map(|a| block(a, 3, len)).collect();
        let (covered, slots, counts) = cover(&blocks, 3, 3, n);
        let covered = Arc::new(covered);
        // Block 5 held not at all, the rest whole.
        let mut decoder = Decoder::new(n);
        let reassembly = Reassembly::default();
        for b in &covered[..5] {
            decoder.note_whole(b);
        }
        for symbol in encode(&covered, &slots, &counts, 3, 0..12u64, real) {
            decoder.add(symbol, Authority::new(1));
        }
        assert!(
            decoder.solve(&reassembly, |_| Vec::new(), 3).is_empty(),
            "not overdue at round 3"
        );
        let decoded = decoder.solve(&reassembly, |_| Vec::new(), 4);
        let source = &covered[5];
        assert_eq!(
            decoded.len(),
            fragments::count(source.serialized_bytes().len()) as usize
        );
        let mut reassembly = Reassembly::default();
        let mut complete = None;
        for (fragment, from) in decoded {
            if let Inserted::Complete(block) = reassembly.insert(fragment, from) {
                complete = Some(block);
            }
        }
        let block = complete.expect("the block is complete");
        assert_eq!(block.serialized_bytes(), source.serialized_bytes());
    }

    #[test]
    fn a_block_held_nothing_of_is_decoded_once_overdue() {
        for real in [true, false] {
            decodes_a_block_held_nothing_of(real, 3000);
            decodes_a_block_held_nothing_of(real, 100);
        }
    }

    #[test]
    fn a_block_not_held_yet_adds_its_fragments_as_unknowns() {
        let n = 6;
        let blocks: Vec<_> = (0..n as u64).map(|a| block(a, 3, 3000)).collect();
        let (covered, slots, counts) = cover(&blocks, 3, 3, n);
        let covered = Arc::new(covered);
        // Block 0 held but for fragment 1, block 5 not at all, the rest whole.
        let mut decoder = Decoder::new(n);
        let mut reassembly = Reassembly::default();
        for fragment in split(&covered[0], |i| i != 1) {
            reassembly.insert(fragment, Authority::new(1));
        }
        for b in &covered[1..5] {
            decoder.note_whole(b);
        }
        // Enough symbols for the fragment missing and the three of block 5.
        for symbol in encode(&covered, &slots, &counts, 3, 0..12u64, true) {
            decoder.add(symbol, Authority::new(1));
        }
        let decoded = decoder.solve(&reassembly, |_| Vec::new(), 0);
        assert_eq!(
            decoded.len(),
            1,
            "block 0's fragment; block 5's are not output"
        );
        let (fragment, _) = &decoded[0];
        assert_eq!(fragment.reference, *covered[0].reference());
        assert_eq!(
            fragment.bytes.as_ref(),
            split(&covered[0], |i| i == 1)[0].bytes.as_ref()
        );
    }

    #[test]
    fn a_symbol_round_trips_on_the_wire_and_one_symbol_alone_is_too_few() {
        let n = 4;
        let blocks: Vec<_> = (0..4).map(|a| block(a, 3, 2000)).collect();
        let (covered, slots, counts) = cover(&blocks, 3, 2, n);
        let covered = Arc::new(covered);
        let symbol = encode(&covered, &slots, &counts, 3, [7], false).remove(0);
        let wire: Symbol = bincode::deserialize(&bincode::serialize(&symbol).unwrap()).unwrap();
        assert_eq!(wire.data().as_ref(), symbol.data().as_ref());
        assert_eq!(wire.slot_list(n), symbol.slot_list(n));
        // Block 0 held in part, block 3 not at all: the symbol waits.
        let mut decoder = Decoder::new(n);
        let mut reassembly = Reassembly::default();
        for fragment in split(&covered[0], |i| i != 0) {
            reassembly.insert(fragment, Authority::new(1));
        }
        decoder.note_whole(&covered[1]);
        decoder.note_whole(&covered[2]);
        decoder.add(wire, Authority::new(1));
        assert!(decoder.solve(&reassembly, |_| Vec::new(), 0).is_empty());
    }

    #[test]
    fn the_poisson_quantile() {
        assert_eq!(poisson_q999(0.0), 0);
        assert!((3..=6).contains(&poisson_q999(1.0)));
        assert!((20..=26).contains(&poisson_q999(10.0)));
    }
}
