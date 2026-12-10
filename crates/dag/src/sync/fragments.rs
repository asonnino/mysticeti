// Copyright (c) Mysten Labs, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Blocks cut into fragments, one per packet, for a datagram transport. A fragment names its
//! block, so a receiver that holds a block in part knows the block at once and asks only for the
//! fragments it lacks. Every holder cuts a block the same way, so fragments from different
//! senders combine.

use std::collections::HashMap;

use minibytes::Bytes;
use serde::{Deserialize, Serialize};

use crate::{
    authority::Authority,
    block::{Block, BlockReference, RoundNumber},
    data::Data,
};

/// The payload of one packet, in bytes (IPv6 at 1500 B, less headers and encryption framing).
pub const PACKET_PAYLOAD: usize = 1380;

/// The header of a fragment on the wire: the block's reference (48 B), the fragment's index and
/// the block's fragment count (2 B each), the block's length (4 B), and the length of its bytes
/// (8 B).
pub const FRAGMENT_HEADER: usize = 64;

/// The block bytes one fragment carries.
pub const FRAGMENT_BYTES: usize = PACKET_PAYLOAD - FRAGMENT_HEADER;

#[derive(Clone, Serialize, Deserialize, Debug)]
pub struct Fragment {
    pub reference: BlockReference,
    pub index: u16,
    pub count: u16,
    /// The length of the whole block, so that a holder of any fragment knows it.
    pub len: u32,
    pub bytes: Bytes,
}

/// The fragments of a block of `len` serialized bytes.
pub fn count(len: usize) -> u16 {
    len.div_ceil(FRAGMENT_BYTES).max(1) as u16
}

/// The bytes on the wire of a block of `len` serialized bytes, cut into fragments.
pub fn wire_bytes(len: usize) -> u64 {
    (len + count(len) as usize * FRAGMENT_HEADER) as u64
}

/// The fragments of `block` whose index `keep` accepts.
pub fn split(block: &Data<Block>, keep: impl Fn(u16) -> bool) -> Vec<Fragment> {
    let bytes = block.serialized_bytes();
    let count = count(bytes.len());
    (0..count)
        .filter(|index| keep(*index))
        .map(|index| {
            let start = index as usize * FRAGMENT_BYTES;
            let end = (start + FRAGMENT_BYTES).min(bytes.len());
            Fragment {
                reference: *block.reference(),
                index,
                count,
                len: bytes.len() as u32,
                bytes: bytes.slice(start..end),
            }
        })
        .collect()
}

/// The length of fragment `index` of a block of `len` bytes.
pub fn fragment_len(len: u32, index: u16) -> usize {
    let start = index as usize * FRAGMENT_BYTES;
    (len as usize).saturating_sub(start).min(FRAGMENT_BYTES)
}

/// A block held in part.
struct Partial {
    parts: Vec<Option<Bytes>>,
    /// The block's length.
    len: u32,
    held: usize,
    /// The peer that sent the last fragment, which holds the block.
    from: Authority,
}

/// What [`Reassembly::insert`] made of a fragment.
pub enum Inserted {
    /// The block is now complete: its bytes deserialize to a block of the reference named.
    Complete(Data<Block>),
    /// The block is still held in part.
    Partial,
    /// The fragment does not fit the fragments held, or the block it completes does not
    /// deserialize to the reference named: every fragment held of it is dropped.
    Rejected,
}

/// The blocks a node holds in part.
#[derive(Default)]
pub struct Reassembly {
    partials: HashMap<BlockReference, Partial>,
}

impl Reassembly {
    /// Add `fragment`, sent by `from`.
    pub fn insert(&mut self, fragment: Fragment, from: Authority) -> Inserted {
        let Fragment {
            reference,
            index,
            count,
            len,
            bytes,
        } = fragment;
        if count == 0
            || count != self::count(len as usize)
            || index >= count
            || bytes.len() != fragment_len(len, index)
        {
            self.partials.remove(&reference);
            return Inserted::Rejected;
        }
        let partial = self.partials.entry(reference).or_insert_with(|| Partial {
            parts: vec![None; count as usize],
            len,
            held: 0,
            from,
        });
        if partial.parts.len() != count as usize || partial.len != len {
            self.partials.remove(&reference);
            return Inserted::Rejected;
        }
        partial.from = from;
        let slot = &mut partial.parts[index as usize];
        if slot.is_none() {
            *slot = Some(bytes);
            partial.held += 1;
        }
        if partial.held < partial.parts.len() {
            return Inserted::Partial;
        }
        let partial = self.partials.remove(&reference).expect("present");
        let mut joined = Vec::new();
        for part in partial.parts {
            joined.extend_from_slice(&part.expect("complete"));
        }
        match Data::<Block>::from_bytes(joined.into()) {
            Ok(block) if *block.reference() == reference => Inserted::Complete(block),
            _ => Inserted::Rejected,
        }
    }

    /// Forget `reference`: its block arrived whole.
    pub fn remove(&mut self, reference: &BlockReference) {
        self.partials.remove(reference);
    }

    /// The fragments of `reference` not held, if it is held in part.
    pub fn missing(&self, reference: &BlockReference) -> Option<Vec<u16>> {
        let partial = self.partials.get(reference)?;
        Some(
            (0..partial.parts.len() as u16)
                .filter(|index| partial.parts[*index as usize].is_none())
                .collect(),
        )
    }

    /// The length of the block of `reference` and the fragments of it held, if it is held in
    /// part.
    pub fn held(&self, reference: &BlockReference) -> Option<(u32, &[Option<Bytes>])> {
        let partial = self.partials.get(reference)?;
        Some((partial.len, &partial.parts))
    }

    /// The blocks held in part, with the peer that sent the last fragment of each, in order.
    pub fn partials(&self) -> Vec<(BlockReference, Authority)> {
        let mut partials: Vec<_> = self
            .partials
            .iter()
            .map(|(reference, partial)| (*reference, partial.from))
            .collect();
        partials.sort();
        partials
    }

    /// Drop the blocks held in part below `round`.
    pub fn prune_below(&mut self, round: RoundNumber) {
        self.partials
            .retain(|reference, _| reference.round >= round);
    }

    pub fn len(&self) -> usize {
        self.partials.len()
    }

    pub fn is_empty(&self) -> bool {
        self.partials.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A test block of about `bytes` serialized bytes, made large by its references.
    fn block(bytes: usize) -> Data<Block> {
        let includes = (0..bytes as u64 / 48)
            .map(|i| BlockReference::new_test(i % 50, 2))
            .collect();
        Data::new(Block::new_for_test(Authority::new(1), 3, includes))
    }

    #[test]
    fn fragments_from_two_senders_combine_into_the_block() {
        let block = block(5000);
        let count = count(block.serialized_bytes().len());
        assert!(count >= 4);
        let mut reassembly = Reassembly::default();
        // The even fragments from one sender, the odd ones from another.
        for fragment in split(&block, |i| i % 2 == 0) {
            assert!(matches!(
                reassembly.insert(fragment, Authority::new(1)),
                Inserted::Partial
            ));
        }
        assert_eq!(
            reassembly.missing(block.reference()).unwrap(),
            (0..count).filter(|i| i % 2 == 1).collect::<Vec<_>>()
        );
        assert_eq!(
            reassembly.partials(),
            vec![(*block.reference(), Authority::new(1))]
        );
        let mut complete = None;
        for fragment in split(&block, |i| i % 2 == 1) {
            if let Inserted::Complete(b) = reassembly.insert(fragment, Authority::new(2)) {
                complete = Some(b);
            }
        }
        let complete = complete.expect("complete");
        assert_eq!(complete.reference(), block.reference());
        assert_eq!(complete.serialized_bytes(), block.serialized_bytes());
        assert!(reassembly.is_empty());
    }

    #[test]
    fn a_forged_fragment_drops_the_block() {
        let block = block(3000);
        let mut fragments = split(&block, |_| true);
        fragments[0].bytes = Bytes::from(vec![0u8; fragments[0].bytes.len()]);
        let mut reassembly = Reassembly::default();
        let last = fragments.pop().unwrap();
        for fragment in fragments {
            reassembly.insert(fragment, Authority::new(2));
        }
        assert!(matches!(
            reassembly.insert(last, Authority::new(2)),
            Inserted::Rejected
        ));
        assert!(reassembly.is_empty());
    }

    #[test]
    fn wire_bytes_add_a_header_per_fragment() {
        assert_eq!(count(0), 1);
        assert_eq!(count(FRAGMENT_BYTES), 1);
        assert_eq!(count(FRAGMENT_BYTES + 1), 2);
        assert_eq!(
            wire_bytes(FRAGMENT_BYTES + 1),
            (FRAGMENT_BYTES + 1 + 2 * FRAGMENT_HEADER) as u64
        );
    }
}
