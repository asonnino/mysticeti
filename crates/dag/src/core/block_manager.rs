// Copyright (c) Mysten Labs, Inc.
// SPDX-License-Identifier: Apache-2.0

use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque},
    sync::Arc,
};

use crate::{
    block::{Block, BlockReference, GENESIS_ROUND, RoundNumber},
    committee::{Committee, Stake, StakeAggregator},
    data::Data,
    storage::BlockReader,
    storage::Storage,
    wal::WalPosition,
};

/// Block manager suspends incoming blocks until they are connected to the existing graph,
/// returning newly connected blocks
pub struct BlockManager {
    /// Keeps all pending blocks.
    blocks_pending: HashMap<BlockReference, Data<Block>>,
    /// Blocks waiting for each `BlockReference`, ordered so they unblock in a fixed order.
    block_references_waiting: HashMap<BlockReference, BTreeSet<BlockReference>>,
    /// Keeps all blocks that need to be synced in order to unblock the processing of other pending
    /// blocks. The indices of the vector correspond the authority indices.
    missing: Vec<HashSet<BlockReference>>,
    /// The highest round of a block each author has had pending; with the admitted blocks, the
    /// highest round seen of each author (a pending block, once admitted, is seen).
    highest_pending: Vec<RoundNumber>,
    block_reader: BlockReader,
    committee: Arc<Committee>,
    /// The state of K-partial admission, under the K-partial designs.
    kpartial: Option<Kpartial>,
}

/// K-partial admission (`WaitsFor`): a held block is admitted once its claims are backed
/// (each claimed leader block has votes from a quorum one round above it among the blocks
/// held), a quorum of the round below it is held, and the window to depth `depth` of each of
/// its references is held, every block there with its claims backed. While `depth` reaches
/// genesis below a block, its references must also be admitted, so that the committer, which
/// still walks whole histories, finds them.
///
/// A block's references to other authors lie one round below and its own reference lower, so
/// its window to depth `depth` is every block reachable from it within `depth` rounds. Each held
/// block not yet admitted carries the depth to which its window is held: the least, over its
/// references, of the rounds down to the reference plus the reference's own depth when the
/// reference is held with its claims backed, or the rounds down to it less one otherwise; capped
/// at `depth`, genesis counting as held to `depth`. An admitted block is held to `depth`.
struct Kpartial {
    depth: u64,
    quorum: Stake,
    /// The depth to which the window of each held block not yet admitted, with its claims
    /// backed, is held.
    held_to: HashMap<BlockReference, u64>,
    /// Held blocks not yet admitted that reference each block.
    dependents: HashMap<BlockReference, Vec<BlockReference>>,
    /// Held blocks not yet admitted with a claim not yet backed, by the claimed block.
    claimers: HashMap<BlockReference, Vec<BlockReference>>,
    /// Held blocks not yet admitted, by round.
    by_round: BTreeMap<RoundNumber, HashSet<BlockReference>>,
}

impl BlockManager {
    pub fn new(block_reader: BlockReader, committee: &Arc<Committee>) -> Self {
        Self {
            blocks_pending: Default::default(),
            block_references_waiting: Default::default(),
            missing: (0..committee.len()).map(|_| HashSet::new()).collect(),
            highest_pending: vec![0; committee.len()],
            block_reader,
            committee: committee.clone(),
            kpartial: None,
        }
    }

    /// Admit blocks by the K-partial rule, with windows to `depth` and the `quorum` of the
    /// commit rule.
    pub fn set_kpartial(&mut self, depth: u64, quorum: Stake) {
        self.kpartial = Some(Kpartial {
            depth,
            quorum,
            held_to: HashMap::new(),
            dependents: HashMap::new(),
            claimers: HashMap::new(),
            by_round: BTreeMap::new(),
        });
    }

    pub fn add_blocks(
        &mut self,
        blocks: Vec<Data<Block>>,
        storage: &mut Storage,
    ) -> Vec<(WalPosition, Data<Block>)> {
        if self.kpartial.is_some() {
            return self.add_blocks_kpartial(blocks, storage);
        }
        let mut blocks: VecDeque<Data<Block>> = blocks.into();
        let mut newly_blocks_processed: Vec<(WalPosition, Data<Block>)> = vec![];
        while let Some(block) = blocks.pop_front() {
            // Update the highest known round number.

            // check whether we have already processed this block and skip it if so.
            let block_reference = block.reference();
            if self.block_reader.block_exists(*block_reference)
                || self.blocks_pending.contains_key(block_reference)
            {
                continue;
            }

            let mut processed = true;
            for included_reference in block.includes() {
                // If we are missing a reference then we insert
                // into pending and update the waiting index
                if !self.block_reader.block_exists(*included_reference) {
                    processed = false;
                    self.block_references_waiting
                        .entry(*included_reference)
                        .or_default()
                        .insert(*block_reference);
                    if !self.blocks_pending.contains_key(included_reference) {
                        self.missing[included_reference.authority.index()]
                            .insert(*included_reference);
                    }
                }
            }
            self.missing[block_reference.authority.index()].remove(block_reference);

            if !processed {
                let highest = &mut self.highest_pending[block_reference.authority.index()];
                *highest = (*highest).max(block_reference.round);
                self.blocks_pending.insert(*block_reference, block);
            } else {
                let block_reference = *block_reference;

                // Block can be processed. So need to update indexes etc
                let position = storage.insert_block(block.clone());
                newly_blocks_processed.push((position, block.clone()));

                // Now unlock any pending blocks, and process them if ready.
                if let Some(waiting_references) =
                    self.block_references_waiting.remove(&block_reference)
                {
                    // For each reference see if its unblocked.
                    for waiting_block_reference in waiting_references {
                        let block_pointer = self
                            .blocks_pending
                            .get(&waiting_block_reference)
                            .expect("Block waiting ref must exist");

                        if block_pointer
                            .includes()
                            .iter()
                            .all(|item_ref| !self.block_references_waiting.contains_key(item_ref))
                        {
                            // No dependencies left, move to
                            // processing queue.
                            let block = self
                                .blocks_pending
                                .remove(&waiting_block_reference)
                                .expect("Block waiting ref must exist");
                            blocks.push_front(block);
                        }
                    }
                }
            }
        }

        newly_blocks_processed
    }

    /// Whether `reference` is held: admitted, or held and waiting.
    fn held(&self, reference: &BlockReference) -> bool {
        self.block_reader.block_exists(*reference) || self.blocks_pending.contains_key(reference)
    }

    /// The depth to which the window of `reference` is held, when it is held with its claims
    /// backed.
    fn held_depth(&self, reference: &BlockReference) -> Option<u64> {
        let kpartial = self.kpartial.as_ref().expect("K-partial");
        if reference.round == GENESIS_ROUND || self.block_reader.block_exists(*reference) {
            return Some(kpartial.depth);
        }
        kpartial.held_to.get(reference).copied()
    }

    /// The depth to which the window of the held block `block` is held, its claims backed.
    fn window_depth(&self, block: &Block) -> u64 {
        let depth = self.kpartial.as_ref().expect("K-partial").depth;
        block
            .includes()
            .iter()
            .map(|include| {
                let down = block.round() - include.round;
                match self.held_depth(include) {
                    Some(held) => down + held,
                    None => down - 1,
                }
            })
            .min()
            .unwrap_or(0)
            .min(depth)
    }

    /// Whether the blocks held one round above `claimed` that reference it come from a quorum.
    fn votes_held(&self, claimed: &BlockReference) -> bool {
        let quorum = self.kpartial.as_ref().expect("K-partial").quorum;
        let mut votes = StakeAggregator::new(quorum);
        let above = claimed.round + 1;
        let admitted = self.block_reader.get_blocks_by_round(above);
        let waiting = self.kpartial.as_ref().and_then(|k| k.by_round.get(&above));
        admitted
            .iter()
            .chain(
                waiting
                    .into_iter()
                    .flatten()
                    .filter_map(|r| self.blocks_pending.get(r)),
            )
            .any(|voter| {
                voter.includes().contains(claimed) && votes.add(voter.author(), &self.committee)
            })
    }

    /// Whether blocks of a quorum of authors are held at `round`.
    fn quorum_held(&self, round: RoundNumber) -> bool {
        if round == GENESIS_ROUND {
            return true;
        }
        let quorum = self.kpartial.as_ref().expect("K-partial").quorum;
        let mut authors = StakeAggregator::new(quorum);
        let admitted = self.block_reader.get_blocks_by_round(round);
        let waiting = self.kpartial.as_ref().and_then(|k| k.by_round.get(&round));
        admitted
            .iter()
            .map(|block| block.author())
            .chain(waiting.into_iter().flatten().map(|r| r.authority))
            .any(|author| authors.add(author, &self.committee))
    }

    /// Whether the held block `block`, not yet admitted, may be admitted.
    fn admissible(&self, block: &Block) -> bool {
        let kpartial = self.kpartial.as_ref().expect("K-partial");
        let backed = kpartial.held_to.contains_key(block.reference());
        backed
            && self.quorum_held(block.round() - 1)
            && block.includes().iter().all(|include| {
                self.held_depth(include)
                    .is_some_and(|held| held >= kpartial.depth)
                    && (kpartial.depth < block.round()
                        || include.round == GENESIS_ROUND
                        || self.block_reader.block_exists(*include))
            })
    }

    /// Hold `blocks` and admit every held block the K-partial rule allows; the admitted, in
    /// the order admitted (a block after any of its references admitted with it).
    fn add_blocks_kpartial(
        &mut self,
        blocks: Vec<Data<Block>>,
        storage: &mut Storage,
    ) -> Vec<(WalPosition, Data<Block>)> {
        // Held blocks whose window depth may have changed, and those that may be admissible.
        let mut changed: VecDeque<BlockReference> = VecDeque::new();
        let mut candidates: BTreeSet<(RoundNumber, BlockReference)> = BTreeSet::new();
        for block in blocks {
            let reference = *block.reference();
            if self.held(&reference) {
                continue;
            }
            let index = reference.authority.index();
            self.highest_pending[index] = self.highest_pending[index].max(reference.round);
            self.missing[index].remove(&reference);
            self.block_references_waiting.remove(&reference);
            for include in block.includes() {
                if !self.held(include) && include.round != GENESIS_ROUND {
                    self.block_references_waiting
                        .entry(*include)
                        .or_default()
                        .insert(reference);
                    self.missing[include.authority.index()].insert(*include);
                }
            }
            let kpartial = self.kpartial.as_mut().expect("K-partial");
            for include in block.includes() {
                kpartial
                    .dependents
                    .entry(*include)
                    .or_default()
                    .push(reference);
                // A vote for a claimed block: its claimers may now be backed.
                if include.round + 1 == reference.round
                    && let Some(claimers) = kpartial.claimers.get(include)
                {
                    changed.extend(claimers.iter().copied());
                }
            }
            kpartial
                .by_round
                .entry(reference.round)
                .or_default()
                .insert(reference);
            // A block one round above may now have its quorum below.
            if let Some(above) = kpartial.by_round.get(&(reference.round + 1)) {
                candidates.extend(above.iter().map(|r| (r.round, *r)));
            }
            for claim in block.claims() {
                kpartial.claimers.entry(*claim).or_default().push(reference);
            }
            // Its dependents' windows may now be held deeper.
            if let Some(dependents) = kpartial.dependents.get(&reference) {
                changed.extend(dependents.iter().copied());
            }
            self.blocks_pending.insert(reference, block);
            changed.push_back(reference);
        }

        // Recompute window depths upwards until they settle.
        while let Some(reference) = changed.pop_front() {
            let Some(block) = self.blocks_pending.get(&reference).cloned() else {
                continue;
            };
            let backed = block.claims().iter().all(|claim| self.votes_held(claim));
            let depth = backed.then(|| self.window_depth(&block));
            let kpartial = self.kpartial.as_mut().expect("K-partial");
            let before = kpartial.held_to.get(&reference).copied();
            if depth == before {
                continue;
            }
            match depth {
                Some(depth) => {
                    kpartial.held_to.insert(reference, depth);
                    for claim in block.claims() {
                        if let Some(claimers) = kpartial.claimers.get_mut(claim) {
                            claimers.retain(|c| *c != reference);
                        }
                    }
                }
                None => {
                    kpartial.held_to.remove(&reference);
                }
            }
            candidates.insert((reference.round, reference));
            if let Some(dependents) = kpartial.dependents.get(&reference) {
                changed.extend(dependents.iter().copied());
                candidates.extend(dependents.iter().map(|r| (r.round, *r)));
            }
        }

        // Admit in increasing round, so that a block's references go first.
        let mut admitted = Vec::new();
        while let Some((_, reference)) = candidates.pop_first() {
            let Some(block) = self.blocks_pending.get(&reference).cloned() else {
                continue;
            };
            if !self.admissible(&block) {
                continue;
            }
            self.blocks_pending.remove(&reference);
            let kpartial = self.kpartial.as_mut().expect("K-partial");
            kpartial.held_to.remove(&reference);
            if let Some(round) = kpartial.by_round.get_mut(&reference.round) {
                round.remove(&reference);
            }
            for include in block.includes() {
                if let Some(dependents) = kpartial.dependents.get_mut(include) {
                    dependents.retain(|d| *d != reference);
                    if dependents.is_empty() {
                        kpartial.dependents.remove(include);
                    }
                }
            }
            // Admitted, it is held to the full depth: its dependents may follow.
            if let Some(dependents) = kpartial.dependents.get(&reference) {
                candidates.extend(dependents.iter().map(|r| (r.round, *r)));
            }
            let position = storage.insert_block(block.clone());
            admitted.push((position, block));
            // Its dependents' depths can only rise: recompute them, and theirs.
            let mut rise: VecDeque<BlockReference> = self
                .kpartial
                .as_ref()
                .and_then(|k| k.dependents.get(&reference))
                .into_iter()
                .flatten()
                .copied()
                .collect();
            while let Some(dependent) = rise.pop_front() {
                let Some(block) = self.blocks_pending.get(&dependent).cloned() else {
                    continue;
                };
                let kpartial = self.kpartial.as_ref().expect("K-partial");
                let Some(&before) = kpartial.held_to.get(&dependent) else {
                    continue;
                };
                let depth = self.window_depth(&block);
                if depth > before {
                    let kpartial = self.kpartial.as_mut().expect("K-partial");
                    kpartial.held_to.insert(dependent, depth);
                    candidates.insert((dependent.round, dependent));
                    if let Some(dependents) = kpartial.dependents.get(&dependent) {
                        rise.extend(dependents.iter().copied());
                    }
                }
            }
        }
        admitted
    }

    /// Under K-partial admission, forget the held blocks below `round` not admitted, and stop
    /// looking for missing blocks there: nothing reads below it.
    pub fn prune_below(&mut self, round: RoundNumber) {
        let Some(kpartial) = self.kpartial.as_mut() else {
            return;
        };
        let below: Vec<BlockReference> = kpartial
            .by_round
            .range(..round)
            .flat_map(|(_, blocks)| blocks.iter().copied())
            .collect();
        kpartial.by_round = kpartial.by_round.split_off(&round);
        for reference in &below {
            self.blocks_pending.remove(reference);
            kpartial.held_to.remove(reference);
        }
        kpartial.dependents.retain(|reference, dependents| {
            dependents.retain(|d| d.round >= round);
            reference.round >= round || !dependents.is_empty()
        });
        kpartial.claimers.retain(|claimed, claimers| {
            claimers.retain(|c| c.round >= round);
            claimed.round >= round && !claimers.is_empty()
        });
        for missing in &mut self.missing {
            missing.retain(|reference| reference.round >= round);
        }
        self.block_references_waiting.retain(|reference, waiting| {
            waiting.retain(|w| w.round >= round);
            reference.round >= round && !waiting.is_empty()
        });
    }

    /// The blocks of `references` held but not yet admitted.
    pub fn held_blocks(&self, references: &[BlockReference]) -> Vec<Data<Block>> {
        references
            .iter()
            .filter_map(|reference| self.blocks_pending.get(reference).cloned())
            .collect()
    }

    /// Under K-partial admission, each claimed block whose votes from a quorum are not held,
    /// with the authors of the held blocks that claim it.
    pub fn unbacked_claims(&self) -> Vec<(BlockReference, Vec<crate::authority::Authority>)> {
        let Some(kpartial) = &self.kpartial else {
            return Vec::new();
        };
        kpartial
            .claimers
            .iter()
            .filter(|(claimed, claimers)| !claimers.is_empty() && !self.votes_held(claimed))
            .map(|(claimed, claimers)| (*claimed, claimers.iter().map(|c| c.authority).collect()))
            .collect()
    }

    pub fn missing_blocks(&self) -> &[HashSet<BlockReference>] {
        &self.missing
    }

    /// The blocks waiting for `reference` to be admitted, in increasing round.
    pub fn waiting_on(
        &self,
        reference: &BlockReference,
    ) -> impl DoubleEndedIterator<Item = &BlockReference> {
        self.block_references_waiting
            .get(reference)
            .into_iter()
            .flatten()
    }

    /// Authors that hold `reference`, nearest first, at most `limit` and none of them `own`: the
    /// authors of the blocks waiting for it, then, under K-partial admission, those of the held
    /// blocks waiting on those, up to `depth` levels. A block holds its references' windows when
    /// its author builds it, so each of them held the missing block. In a sparse DAG a block may
    /// be referenced by its author's next block alone, whose author may have crashed.
    pub fn holders_of(
        &self,
        reference: &BlockReference,
        own: crate::authority::Authority,
        limit: usize,
    ) -> Vec<crate::authority::Authority> {
        let mut holders = Vec::new();
        let mut level: Vec<BlockReference> = self.waiting_on(reference).rev().copied().collect();
        let mut seen: HashSet<BlockReference> = level.iter().copied().collect();
        let depth = self.kpartial.as_ref().map_or(1, |k| k.depth.max(1));
        for _ in 0..depth {
            for waiter in &level {
                if waiter.authority != own && !holders.contains(&waiter.authority) {
                    holders.push(waiter.authority);
                    if holders.len() == limit {
                        return holders;
                    }
                }
            }
            let Some(kpartial) = &self.kpartial else {
                break;
            };
            let mut next = Vec::new();
            for waiter in &level {
                for dependent in kpartial.dependents.get(waiter).into_iter().flatten() {
                    if seen.insert(*dependent) {
                        next.push(*dependent);
                    }
                }
            }
            if next.is_empty() {
                break;
            }
            next.sort_by_key(|r| std::cmp::Reverse(*r));
            level = next;
        }
        holders
    }

    /// The highest round of a block each author has had pending, indexed by author.
    pub fn highest_pending(&self) -> &[RoundNumber] {
        &self.highest_pending
    }

    /// The gaps in the windows of the held blocks not yet admitted, by their window bitmaps:
    /// for each such block (a root), the most recent first and at most `roots` of them, the slots
    /// of its window at which the replica holds no block and knows no reference, each slot once,
    /// with the root's holders: its author, then the authors of the held blocks that reference
    /// it, at most `limit`, none of them `own`.
    pub fn window_gaps(
        &self,
        roots: usize,
        own: crate::authority::Authority,
        limit: usize,
    ) -> Vec<WindowGap> {
        let n = self.committee.len();
        let mut pending: Vec<&Data<Block>> = self.blocks_pending.values().collect();
        pending.sort_by_key(|block| std::cmp::Reverse(*block.reference()));
        let mut held: HashSet<(crate::authority::Authority, RoundNumber)> = self
            .blocks_pending
            .keys()
            .map(|reference| (reference.authority, reference.round))
            .collect();
        held.extend(
            self.missing
                .iter()
                .flatten()
                .map(|reference| (reference.authority, reference.round)),
        );
        let mut gaps = Vec::new();
        for block in pending.into_iter().filter(|b| !b.window_bytes().is_empty()) {
            if gaps.len() == roots {
                break;
            }
            let Some(window) = block.window(n) else {
                continue;
            };
            let mut slots = Vec::new();
            for slot in window.slots() {
                if slot.1 == GENESIS_ROUND || held.contains(&slot) {
                    continue;
                }
                if !self
                    .block_reader
                    .get_blocks_at_authority_round(slot.0, slot.1)
                    .is_empty()
                {
                    continue;
                }
                held.insert(slot);
                slots.push(slot);
            }
            if slots.is_empty() {
                continue;
            }
            let root = *block.reference();
            let mut holders = Vec::new();
            if root.authority != own {
                holders.push(root.authority);
            }
            let dependents = self
                .kpartial
                .as_ref()
                .and_then(|k| k.dependents.get(&root))
                .into_iter()
                .flatten()
                .chain(self.waiting_on(&root));
            for dependent in dependents {
                if holders.len() == limit {
                    break;
                }
                if dependent.authority != own && !holders.contains(&dependent.authority) {
                    holders.push(dependent.authority);
                }
            }
            gaps.push(WindowGap {
                root,
                slots,
                holders,
            });
        }
        gaps
    }
}

/// Slots of a held block's window at which the replica holds no block ([`BlockManager::window_gaps`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WindowGap {
    /// The held block whose window bitmap names the slots.
    pub root: BlockReference,
    /// The slots, `(author, round)`.
    pub slots: Vec<(crate::authority::Authority, RoundNumber)>,
    /// Authors that hold the root's window, its author first.
    pub holders: Vec<crate::authority::Authority>,
}

#[cfg(test)]
mod tests {
    use rand::{SeedableRng, prelude::StdRng};

    use super::*;
    use crate::block::test::Dag;

    #[test]
    fn test_block_manager_add_block() {
        let dag =
            Dag::draw("A1:[A0, B0]; B1:[A0, B0]; B2:[A0, B1]; A2:[A1, B2]").add_genesis_blocks();
        assert_eq!(dag.len(), 6); // 4 blocks in dag + 2 genesis
        for seed in 0..100u8 {
            let mut storage = Storage::new_for_test(&dag.committee());
            println!("Seed {seed}");
            let iter = dag.random_iter(&mut rng(seed));
            let mut bm = BlockManager::new(storage.block_reader().clone(), &dag.committee());
            let mut processed_blocks = HashSet::new();
            for block in iter {
                let processed = bm.add_blocks(vec![block.clone()], &mut storage);
                print!("Adding {:?}:", block.reference());
                for (_, p) in processed {
                    print!("{:?},", p.reference());
                    if !processed_blocks.insert(*p.reference()) {
                        panic!("Block {:?} processed twice", p.reference());
                    }
                }
                println!();
            }
            assert_eq!(bm.block_references_waiting.len(), 0);
            assert_eq!(bm.blocks_pending.len(), 0);
            assert_eq!(processed_blocks.len(), dag.len());
            assert_eq!(bm.block_reader.len_expensive(), dag.len());
            println!("======");
        }
    }

    /// Four authors of stake 1 (quorum 3); every block of `round` by `author` references its
    /// own block one round below and those of the other three.
    fn dense(author: u64, round: RoundNumber) -> Data<Block> {
        let mut includes = vec![BlockReference::new_test(author, round - 1)];
        includes.extend(
            (0..4)
                .filter(|&a| a != author)
                .map(|a| BlockReference::new_test(a, round - 1)),
        );
        Data::new(Block::new_for_test(
            crate::authority::Authority::new(author),
            round,
            includes,
        ))
    }

    fn rounds(range: std::ops::RangeInclusive<RoundNumber>) -> Vec<Data<Block>> {
        range
            .flat_map(|round| (0..4).map(move |a| dense(a, round)))
            .collect()
    }

    fn kpartial_manager(depth: u64) -> (BlockManager, Storage) {
        let committee = Committee::new_test(vec![1; 4]);
        let storage = Storage::new_for_test(&committee);
        let mut manager = BlockManager::new(storage.block_reader().clone(), &committee);
        manager.set_kpartial(depth, 3);
        (manager, storage)
    }

    fn admitted(
        manager: &mut BlockManager,
        storage: &mut Storage,
        blocks: Vec<Data<Block>>,
    ) -> Vec<(u64, RoundNumber)> {
        let mut out: Vec<_> = manager
            .add_blocks(blocks, storage)
            .into_iter()
            .map(|(_, b)| (b.author().as_u64(), b.round()))
            .collect();
        out.sort_by_key(|&(a, r)| (r, a));
        out
    }

    #[test]
    fn kpartial_at_a_depth_reaching_genesis_admits_like_stock() {
        let blocks = rounds(1..=6);
        for seed in 0..50u8 {
            let (mut manager, mut storage) = kpartial_manager(100);
            let mut order = blocks.clone();
            use rand::seq::SliceRandom;
            order.shuffle(&mut rng(seed));
            let mut seen = HashSet::new();
            for block in order {
                for (_, block) in manager.add_blocks(vec![block], &mut storage) {
                    // Every reference was admitted before it.
                    for include in block.includes() {
                        assert!(
                            include.round == 0 || seen.contains(include),
                            "{block:?} before {include:?}"
                        );
                    }
                    assert!(seen.insert(*block.reference()));
                }
            }
            assert_eq!(seen.len(), 24);
        }
    }

    #[test]
    fn kpartial_admits_on_the_windows_without_the_history_below() {
        // Rounds 1 and 2 withheld; at depth 2 the blocks of round 6 have their windows (rounds
        // 3 to 5) held, but those of rounds 3 to 5 do not, and stay held, unadmitted.
        let (mut manager, mut storage) = kpartial_manager(2);
        assert!(admitted(&mut manager, &mut storage, rounds(3..=5)).is_empty());
        let six = admitted(&mut manager, &mut storage, rounds(6..=6));
        assert_eq!(six, (0..4).map(|a| (a, 6)).collect::<Vec<_>>());
        // The rounds below the windows are not missing: they are held.
        assert!(
            manager
                .missing_blocks()
                .iter()
                .flatten()
                .all(|m| m.round <= 2)
        );
    }

    #[test]
    fn window_gaps_name_the_slots_held_by_no_block_nor_reference() {
        let (mut manager, mut storage) = kpartial_manager(2);
        // A block of round 6 whose window bitmap names every slot of rounds 3 to 5; only it is
        // held. The slots of round 5 are its references, known missing; those of rounds 3 and 4
        // are gaps, asked of its author.
        let window: Vec<BlockReference> = rounds(3..=5).iter().map(|b| *b.reference()).collect();
        let root = Data::new(
            Block::new_for_test(
                crate::authority::Authority::new(0),
                6,
                rounds(5..=5).iter().map(|b| *b.reference()).collect(),
            )
            .with_window(crate::window::Window::of(6, 4, 4, &window).encode()),
        );
        assert!(admitted(&mut manager, &mut storage, vec![root.clone()]).is_empty());
        let own = crate::authority::Authority::new(3);
        let gaps = manager.window_gaps(8, own, 4);
        assert_eq!(gaps.len(), 1);
        assert_eq!(gaps[0].root, *root.reference());
        assert_eq!(gaps[0].holders, vec![crate::authority::Authority::new(0)]);
        let mut slots: Vec<_> = gaps[0]
            .slots
            .iter()
            .map(|(a, r)| (a.as_u64(), *r))
            .collect();
        slots.sort_by_key(|&(a, r)| (r, a));
        assert_eq!(
            slots,
            (3..=4)
                .flat_map(|r| (0..4).map(move |a| (a, r)))
                .collect::<Vec<_>>()
        );
        // Once round 4 is held, its references name round 3, now missing by reference: no gap.
        admitted(&mut manager, &mut storage, rounds(4..=4));
        assert!(manager.missing_blocks()[1].contains(&BlockReference::new_test(1, 3)));
        assert!(manager.window_gaps(8, own, 4).is_empty());
    }

    #[test]
    fn kpartial_waits_for_a_hole_in_a_window() {
        let (mut manager, mut storage) = kpartial_manager(2);
        let mut blocks = rounds(3..=6);
        // Withhold B4, within the windows of every block of round 5.
        let hole = blocks
            .iter()
            .position(|b| b.author().as_u64() == 1 && b.round() == 4)
            .unwrap();
        let withheld = blocks.remove(hole);
        assert!(admitted(&mut manager, &mut storage, blocks).is_empty());
        assert!(manager.missing_blocks()[1].contains(withheld.reference()));
        let after = admitted(&mut manager, &mut storage, vec![withheld]);
        assert_eq!(after, (0..4).map(|a| (a, 6)).collect::<Vec<_>>());
    }

    #[test]
    fn kpartial_waits_for_the_votes_behind_a_claim() {
        let (mut manager, mut storage) = kpartial_manager(100);
        assert_eq!(admitted(&mut manager, &mut storage, rounds(1..=1)).len(), 4);
        // A block of round 2 that claims A1 before any vote for it is held.
        let claimer = Data::new(
            Block::new_for_test(
                crate::authority::Authority::new(3),
                2,
                dense(3, 2).includes().clone(),
            )
            .with_claims(vec![BlockReference::new_test(0, 1)]),
        );
        assert!(admitted(&mut manager, &mut storage, vec![claimer]).is_empty());
        // The pull asks the claimer for the votes.
        let unbacked = manager.unbacked_claims();
        assert_eq!(unbacked.len(), 1);
        assert_eq!(unbacked[0].0, BlockReference::new_test(0, 1));
        assert_eq!(unbacked[0].1, vec![crate::authority::Authority::new(3)]);
        // Two votes from round 2 (with the claimer's own, three: a quorum).
        let votes = admitted(&mut manager, &mut storage, vec![dense(0, 2), dense(1, 2)]);
        assert_eq!(votes, vec![(0, 2), (1, 2), (3, 2)]);
        assert!(manager.unbacked_claims().is_empty());
    }

    #[test]
    fn kpartial_prunes_held_blocks_and_missing_ones_below_a_round() {
        let (mut manager, mut storage) = kpartial_manager(2);
        // Rounds 3 to 5 held without rounds 1 and 2: rounds 3 to 5 wait, round 2 is missing.
        assert!(admitted(&mut manager, &mut storage, rounds(3..=5)).is_empty());
        assert!(
            manager
                .missing_blocks()
                .iter()
                .flatten()
                .any(|m| m.round == 2)
        );
        manager.prune_below(4);
        assert!(manager.blocks_pending.keys().all(|r| r.round >= 4));
        assert_eq!(manager.blocks_pending.len(), 8);
        assert!(
            manager
                .missing_blocks()
                .iter()
                .flatten()
                .all(|m| m.round >= 4)
        );
        // What remains still admits: round 6 has its windows (rounds 4 and 5) held.
        let six = admitted(&mut manager, &mut storage, rounds(6..=6));
        assert_eq!(six.len(), 4);
    }

    fn rng(s: u8) -> StdRng {
        let mut seed = [0; 32];
        seed[0] = s;
        StdRng::from_seed(seed)
    }
}
