// Copyright (c) Mysten Labs, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Per-node events of a run, recorded for offline analysis: when each block is built and
//! admitted, and when each leader slot is decided.

use std::sync::Mutex;

use serde::{Deserialize, Serialize};

use crate::{
    authority::Authority,
    block::{BlockReference, RoundNumber},
    consensus::{DirectCommitPath, IndirectCommitPath, LeaderStatus},
};

/// A block as the events name it: its author, round, and digest in hex.
#[derive(Clone, Debug, Eq, PartialEq, Hash, Serialize, Deserialize)]
pub struct BlockId {
    pub author: Authority,
    pub round: RoundNumber,
    pub digest: String,
}

impl From<&BlockReference> for BlockId {
    fn from(reference: &BlockReference) -> Self {
        const HEX: &[u8; 16] = b"0123456789abcdef";
        let mut digest = String::with_capacity(2 * reference.digest.as_ref().len());
        for byte in reference.digest.as_ref() {
            digest.push(HEX[(byte >> 4) as usize] as char);
            digest.push(HEX[(byte & 15) as usize] as char);
        }
        Self {
            author: reference.authority,
            round: reference.round,
            digest,
        }
    }
}

/// How a leader slot was decided.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Decision {
    FastCommit,
    SlowCommit,
    IndirectCommitCertificate,
    IndirectCommitWeak,
    DirectSkip,
    IndirectSkip,
}

/// How a block came to be held whole.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum HeldVia {
    /// In one message.
    Block,
    /// Put together from fragments received.
    Fragments,
    /// Completed by fragments decoded from symbols.
    Decoded,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "event", rename_all = "kebab-case")]
pub enum Event {
    /// `node` built `block`, which references `includes`.
    Built {
        node: Authority,
        block: BlockId,
        includes: Vec<BlockId>,
        /// The claims of the block (K-partial sparse design); empty otherwise.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        claims: Vec<BlockId>,
        /// The block's encoded size, in bytes.
        bytes: u64,
        time_ns: u64,
    },
    /// `node` admitted `block` into its DAG.
    Admitted {
        node: Authority,
        block: BlockId,
        time_ns: u64,
    },
    /// `node` first held `block` whole, from `from` by `via` (whether admitted or not).
    Held {
        node: Authority,
        block: BlockId,
        via: HeldVia,
        from: Authority,
        time_ns: u64,
    },
    /// `node` output the committed `leader` with `blocks`, in ledger order (the leader's
    /// sub-DAG less what was output before).
    Output {
        node: Authority,
        leader: BlockId,
        blocks: Vec<BlockId>,
        time_ns: u64,
    },
    /// `node`'s own `block` was output by no committed leader within D rounds: it never enters
    /// the ledger, and its transactions are proposed again (K-partial designs).
    Excluded {
        node: Authority,
        block: BlockId,
        transactions: u64,
        time_ns: u64,
    },
    /// `node` decided the slot of `leader` at `round`; `block` is the committed leader block.
    Decided {
        node: Authority,
        leader: Authority,
        round: RoundNumber,
        decision: Decision,
        block: Option<BlockId>,
        time_ns: u64,
    },
}

impl Event {
    /// The event of `node` deciding `status`, or `None` while the slot is undecided.
    pub fn decided(node: Authority, status: &LeaderStatus, time_ns: u64) -> Option<Self> {
        let (decision, block) = match status {
            LeaderStatus::DirectCommit(block, DirectCommitPath::Fast) => {
                (Decision::FastCommit, Some(BlockId::from(block.reference())))
            }
            LeaderStatus::DirectCommit(block, DirectCommitPath::Slow) => {
                (Decision::SlowCommit, Some(BlockId::from(block.reference())))
            }
            LeaderStatus::IndirectCommit(block, IndirectCommitPath::Certificate) => (
                Decision::IndirectCommitCertificate,
                Some(BlockId::from(block.reference())),
            ),
            LeaderStatus::IndirectCommit(block, IndirectCommitPath::WeakQuorum) => (
                Decision::IndirectCommitWeak,
                Some(BlockId::from(block.reference())),
            ),
            LeaderStatus::DirectSkip(..) => (Decision::DirectSkip, None),
            LeaderStatus::IndirectSkip(..) => (Decision::IndirectSkip, None),
            LeaderStatus::Undecided(..) => return None,
        };
        Some(Self::Decided {
            node,
            leader: status.authority(),
            round: status.round(),
            decision,
            block,
            time_ns,
        })
    }
}

/// Where a node's events go.
pub trait EventSink: Send + Sync + 'static {
    fn record(&self, event: Event);
}

/// Keeps every event in memory, in the order recorded.
#[derive(Default)]
pub struct EventLog {
    events: Mutex<Vec<Event>>,
}

impl EventLog {
    pub fn take(&self) -> Vec<Event> {
        std::mem::take(&mut self.events.lock().expect("event log poisoned"))
    }
}

impl EventSink for EventLog {
    fn record(&self, event: Event) {
        self.events.lock().expect("event log poisoned").push(event);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{block::Block, data::Data};

    #[test]
    fn undecided_slots_record_nothing() {
        let status = LeaderStatus::Undecided(Authority::from(1usize), 3);
        assert_eq!(Event::decided(Authority::from(0usize), &status, 7), None);
    }

    #[test]
    fn a_commit_names_its_block() {
        let block = Data::new(Block::new_for_test(Authority::from(1usize), 3, vec![]));
        let status = LeaderStatus::DirectCommit(block.clone(), DirectCommitPath::Slow);
        let event = Event::decided(Authority::from(0usize), &status, 7).expect("decided");
        assert_eq!(
            event,
            Event::Decided {
                node: Authority::from(0usize),
                leader: Authority::from(1usize),
                round: 3,
                decision: Decision::SlowCommit,
                block: Some(BlockId::from(block.reference())),
                time_ns: 7,
            }
        );
    }

    #[test]
    fn the_log_returns_events_in_order() {
        let log = EventLog::default();
        let skip = LeaderStatus::DirectSkip(Authority::from(2usize), 4);
        let event = Event::decided(Authority::from(0usize), &skip, 1).expect("decided");
        log.record(event.clone());
        log.record(event.clone());
        assert_eq!(log.take(), vec![event.clone(), event]);
        assert!(log.take().is_empty());
    }
}
