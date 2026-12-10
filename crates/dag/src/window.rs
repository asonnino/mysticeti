// Copyright (c) Mysten Labs, Inc.
// SPDX-License-Identifier: Apache-2.0

//! The window bitmap a block carries (sparse K-partial plan, P6): for the block of round `r`, the
//! slots `(author, round)` of the blocks within its window, the blocks it reaches by references
//! down to round `r - K - 1`, as `K + 2` rows of `n` bits, row `i` for round `r - i`. A hint for
//! pulls, not a validity condition: a receiver holding the block asks for the window's blocks it
//! lacks in one request.
//!
//! Encoding. The two top rows are not sent: the block's own round holds no block of the window,
//! and the round below holds exactly the block's references there, which the block carries. Each
//! lower row is sent as itself or XORed with the row above, whichever runs shorter (the rows of
//! a dense window are nearly full, so a full row below a scattered one runs short as itself).
//! A flag byte, the row count (all rows) as a varint, then either the lower rows raw (`n` bits
//! each, packed) or a mask (one bit per lower row: XORed with the row above) and each lower row
//! as alternating run lengths (varints, starting with a run of zeros); the shorter of the two.
//! The decoder rejects a row count above [`MAX_ROWS`], runs that overrun a row, and trailing
//! bytes.

use std::collections::HashSet;

use crate::{
    authority::Authority,
    block::{BlockReference, RoundNumber},
};

/// The most rows a decoded bitmap may have.
pub const MAX_ROWS: usize = 64;

const RAW: u8 = 0;
const RUNS: u8 = 1;

/// A window bitmap: `rows[i][a]` is set when the window holds a block of author `a` at round
/// `top - i`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Window {
    pub top: RoundNumber,
    pub rows: Vec<Vec<bool>>,
}

impl Window {
    /// The window of `references`, the blocks of a block of round `top`, down to `rows` rows.
    pub fn of(top: RoundNumber, n: usize, rows: usize, references: &[BlockReference]) -> Self {
        let mut bits = vec![vec![false; n]; rows];
        for reference in references {
            let Some(row) = top.checked_sub(reference.round) else {
                continue;
            };
            let author = reference.authority.index();
            if (row as usize) < rows && author < n {
                bits[row as usize][author] = true;
            }
        }
        Self { top, rows: bits }
    }

    /// The slots the window holds a block at.
    pub fn slots(&self) -> Vec<(Authority, RoundNumber)> {
        let mut slots = Vec::new();
        for (row, bits) in self.rows.iter().enumerate() {
            let Some(round) = self.top.checked_sub(row as u64) else {
                break;
            };
            for (author, bit) in bits.iter().enumerate() {
                if *bit {
                    slots.push((Authority::from(author), round));
                }
            }
        }
        slots
    }

    /// The encoding, raw or by runs, whichever is shorter.
    pub fn encode(&self) -> Vec<u8> {
        let lower = self.rows.get(2..).unwrap_or_default();
        let mut raw = vec![RAW];
        varint(&mut raw, self.rows.len() as u64);
        let mut byte = 0u8;
        let mut used = 0;
        for bit in lower.iter().flatten() {
            byte |= (*bit as u8) << used;
            used += 1;
            if used == 8 {
                raw.push(byte);
                byte = 0;
                used = 0;
            }
        }
        if used > 0 {
            raw.push(byte);
        }
        let mut runs = vec![RUNS];
        varint(&mut runs, self.rows.len() as u64);
        let mut mask = vec![0u8; lower.len().div_ceil(8)];
        let mut body = Vec::new();
        for (i, row) in lower.iter().enumerate() {
            let plain = run_lengths(row.iter().copied());
            let above = &self.rows[i + 1];
            let xored = run_lengths(row.iter().zip(above).map(|(a, b)| a ^ b));
            if xored.len() < plain.len() {
                mask[i / 8] |= 1 << (i % 8);
                body.extend(xored);
            } else {
                body.extend(plain);
            }
        }
        runs.extend(mask);
        runs.extend(body);
        if runs.len() < raw.len() { runs } else { raw }
    }

    /// The window of a block of round `top` with references `includes`, from its encoding, for
    /// a committee of `n`; `None` if the encoding is malformed.
    pub fn decode(
        top: RoundNumber,
        n: usize,
        includes: &[BlockReference],
        bytes: &[u8],
    ) -> Option<Self> {
        let (&flag, mut rest) = bytes.split_first()?;
        let rows = read_varint(&mut rest)? as usize;
        if rows > MAX_ROWS {
            return None;
        }
        let mut window = Self::of(top, n, rows.min(2), includes);
        window.rows.resize(rows, vec![false; n]);
        let lower = rows.saturating_sub(2);
        match flag {
            RAW => {
                if rest.len() != (lower * n).div_ceil(8) {
                    return None;
                }
                for (i, bit) in window.rows.iter_mut().skip(2).flatten().enumerate() {
                    *bit = rest[i / 8] >> (i % 8) & 1 == 1;
                }
            }
            RUNS => {
                let (mask, body) = rest.split_at_checked(lower.div_ceil(8))?;
                rest = body;
                for i in 0..lower {
                    let row = i + 2;
                    let mut at = 0usize;
                    let mut value = false;
                    while at < n {
                        let run = read_varint(&mut rest)? as usize;
                        if run > n - at {
                            return None;
                        }
                        for bit in &mut window.rows[row][at..at + run] {
                            *bit = value;
                        }
                        at += run;
                        value = !value;
                    }
                    if mask[i / 8] >> (i % 8) & 1 == 1 {
                        let (done, current) = window.rows.split_at_mut(row);
                        for (bit, above) in current[0].iter_mut().zip(&done[row - 1]) {
                            *bit ^= above;
                        }
                    }
                }
                if !rest.is_empty() {
                    return None;
                }
            }
            _ => return None,
        }
        Some(window)
    }
}

/// Rows of bits (the slots a coded symbol covers), each run-length encoded as itself or XORed
/// with the row above, whichever is shorter: the row count, a mask of the rows XORed, the runs.
pub fn encode_rows(rows: &[Vec<bool>]) -> Vec<u8> {
    let mut out = Vec::new();
    varint(&mut out, rows.len() as u64);
    let mut mask = vec![0u8; rows.len().div_ceil(8)];
    let mut body = Vec::new();
    for (i, row) in rows.iter().enumerate() {
        let plain = run_lengths(row.iter().copied());
        let xored = (i > 0).then(|| run_lengths(row.iter().zip(&rows[i - 1]).map(|(a, b)| a ^ b)));
        match xored {
            Some(xored) if xored.len() < plain.len() => {
                mask[i / 8] |= 1 << (i % 8);
                body.extend(xored);
            }
            _ => body.extend(plain),
        }
    }
    out.extend(mask);
    out.extend(body);
    out
}

/// The rows of `n` bits [`encode_rows`] encoded; `None` if malformed or above [`MAX_ROWS`].
pub fn decode_rows(n: usize, bytes: &[u8]) -> Option<Vec<Vec<bool>>> {
    let mut rest = bytes;
    let count = read_varint(&mut rest)? as usize;
    if count > MAX_ROWS {
        return None;
    }
    let (mask, body) = rest.split_at_checked(count.div_ceil(8))?;
    rest = body;
    let mut rows = vec![vec![false; n]; count];
    for i in 0..count {
        let mut at = 0usize;
        let mut value = false;
        while at < n {
            let run = read_varint(&mut rest)? as usize;
            if run > n - at {
                return None;
            }
            for bit in &mut rows[i][at..at + run] {
                *bit = value;
            }
            at += run;
            value = !value;
        }
        if mask[i / 8] >> (i % 8) & 1 == 1 {
            if i == 0 {
                return None;
            }
            let (done, current) = rows.split_at_mut(i);
            for (bit, above) in current[0].iter_mut().zip(&done[i - 1]) {
                *bit ^= above;
            }
        }
    }
    rest.is_empty().then_some(rows)
}

/// The alternating run lengths of `bits`, starting with a run of zeros, as varints.
fn run_lengths(bits: impl Iterator<Item = bool>) -> Vec<u8> {
    let mut out = Vec::new();
    let mut value = false;
    let mut run = 0u64;
    for bit in bits {
        if bit == value {
            run += 1;
        } else {
            varint(&mut out, run);
            value = bit;
            run = 1;
        }
    }
    varint(&mut out, run);
    out
}

/// The blocks of `round` and below, down to `lowest`, reachable from `start` by references, as
/// `references(block)` gives them; `start` included.
pub fn reach(
    start: &[BlockReference],
    lowest: RoundNumber,
    mut references: impl FnMut(&BlockReference) -> Option<Vec<BlockReference>>,
) -> Vec<BlockReference> {
    let mut seen: HashSet<BlockReference> = HashSet::new();
    let mut stack: Vec<BlockReference> = Vec::new();
    for reference in start {
        if reference.round >= lowest && seen.insert(*reference) {
            stack.push(*reference);
        }
    }
    while let Some(reference) = stack.pop() {
        for below in references(&reference).unwrap_or_default() {
            if below.round >= lowest && seen.insert(below) {
                stack.push(below);
            }
        }
    }
    let mut out: Vec<_> = seen.into_iter().collect();
    out.sort();
    out
}

pub(crate) fn varint(out: &mut Vec<u8>, mut value: u64) {
    loop {
        let byte = (value & 0x7f) as u8;
        value >>= 7;
        if value == 0 {
            out.push(byte);
            return;
        }
        out.push(byte | 0x80);
    }
}

pub(crate) fn read_varint(bytes: &mut &[u8]) -> Option<u64> {
    let mut value = 0u64;
    for shift in (0..64).step_by(7) {
        let (&byte, rest) = bytes.split_first()?;
        *bytes = rest;
        value |= ((byte & 0x7f) as u64) << shift;
        if byte & 0x80 == 0 {
            return Some(value);
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The window of a block of round 20 reaching the slots `set` (row, author); its references
    /// are the slots of row 1.
    fn window(n: usize, rows: usize, set: &[(usize, usize)]) -> (Window, Vec<BlockReference>) {
        let references: Vec<_> = set
            .iter()
            .map(|&(row, author)| BlockReference::new_test(author as u64, 20 - row as u64))
            .collect();
        let includes = references
            .iter()
            .filter(|r| r.round == 19)
            .copied()
            .collect();
        (Window::of(20, n, rows, &references), includes)
    }

    #[test]
    fn a_window_decodes_to_itself_raw_or_by_runs() {
        // References scattered over row 1, the rows below full but for one hole: by runs, short.
        let dense: Vec<_> = (0..50)
            .filter(|a| a % 3 != 0)
            .map(|a| (1, a))
            .chain((2..8).flat_map(|row| (0..50).filter(move |a| *a != 7).map(move |a| (row, a))))
            .collect();
        // Scattered bits in every row: raw is shorter.
        let scattered: Vec<_> = (1..8)
            .flat_map(|row| {
                (0..50)
                    .filter(move |a| (a * 7 + row) % 3 == 0)
                    .map(move |a| (row, a))
            })
            .collect();
        for (set, short) in [(dense, true), (scattered, false), (vec![], true)] {
            let (original, includes) = window(50, 8, &set);
            let bytes = original.encode();
            assert!(bytes.len() <= 2 + (50 * 6usize).div_ceil(8));
            if short {
                assert!(bytes.len() <= 16, "{} B", bytes.len());
            }
            assert_eq!(Window::decode(20, 50, &includes, &bytes), Some(original));
        }
    }

    #[test]
    fn rows_decode_to_themselves() {
        let full = vec![true; 50];
        let mut holes = full.clone();
        holes[3] = false;
        holes[40] = false;
        let scattered: Vec<bool> = (0..50).map(|a| a % 3 == 0).collect();
        for rows in [
            vec![full.clone(), holes.clone()],
            vec![scattered, full],
            vec![],
        ] {
            let bytes = encode_rows(&rows);
            assert_eq!(decode_rows(50, &bytes), Some(rows));
        }
        assert!(encode_rows(&[vec![true; 50], holes]).len() <= 10);
        assert!(
            decode_rows(50, &[1, 1, 50]).is_none(),
            "the first row XORed"
        );
    }

    #[test]
    fn malformed_encodings_are_rejected() {
        let (window, includes) = window(10, 4, &[(1, 1), (2, 9), (3, 4)]);
        let bytes = window.encode();
        let decode = |bytes: &[u8]| Window::decode(20, 10, &includes, bytes);
        assert!(decode(&bytes[..bytes.len() - 1]).is_none());
        assert!(decode(&[RUNS, 3, 0, 11]).is_none(), "a run past the row");
        assert!(decode(&[RUNS, 65]).is_none(), "too many rows");
        assert!(decode(&[9, 0]).is_none(), "an unknown flag");
        assert!(decode(&[RUNS, 3, 0, 10, 0]).is_none(), "trailing bytes");
    }

    #[test]
    fn the_window_of_references_marks_their_slots() {
        let references = vec![
            BlockReference::new_test(1, 19),
            BlockReference::new_test(3, 17),
            BlockReference::new_test(2, 5),
        ];
        let window = Window::of(20, 4, 4, &references);
        assert_eq!(
            window.slots(),
            vec![(Authority::from(1usize), 19), (Authority::from(3usize), 17)]
        );
    }
}
