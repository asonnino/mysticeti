// Copyright (c) Mysten Labs, Inc.
// SPDX-License-Identifier: Apache-2.0

use std::{
    collections::{BTreeSet, HashMap, HashSet, VecDeque},
    sync::Arc,
};

use crate::{
    block::{Block, BlockReference, RoundNumber},
    committee::Committee,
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
}

impl BlockManager {
    pub fn new(block_reader: BlockReader, committee: &Arc<Committee>) -> Self {
        Self {
            blocks_pending: Default::default(),
            block_references_waiting: Default::default(),
            missing: (0..committee.len()).map(|_| HashSet::new()).collect(),
            highest_pending: vec![0; committee.len()],
            block_reader,
        }
    }

    pub fn add_blocks(
        &mut self,
        blocks: Vec<Data<Block>>,
        storage: &mut Storage,
    ) -> Vec<(WalPosition, Data<Block>)> {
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

    /// The highest round of a block each author has had pending, indexed by author.
    pub fn highest_pending(&self) -> &[RoundNumber] {
        &self.highest_pending
    }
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

    fn rng(s: u8) -> StdRng {
        let mut seed = [0; 32];
        seed[0] = s;
        StdRng::from_seed(seed)
    }
}
