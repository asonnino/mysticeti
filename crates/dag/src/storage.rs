// Copyright (c) Mysten Labs, Inc.
// SPDX-License-Identifier: Apache-2.0

pub(crate) mod block_store;
mod reader;
pub(crate) mod state;
pub(crate) mod wal;

use std::{io, path::Path, sync::Arc};

use crate::{
    authority::Authority, block::Block, committee::Committee, data::Data, metrics::Metrics,
};

use self::{
    block_store::{OwnBlockData, WAL_ENTRY_BLOCK, WAL_ENTRY_COMMIT, WAL_ENTRY_PAYLOAD},
    wal::{WalWriter, open_file_for_wal, walf},
};

pub use self::block_store::{BlockReader, CommitData};
pub use self::state::RecoveredState;
pub use self::wal::{WalPosition, WalSyncer};

pub struct Storage {
    wal_writer: WalWriter,
    reader: BlockReader,
    /// The serialized commit batches, kept here when the WAL keeps nothing.
    commits: Option<Vec<Vec<u8>>>,
}

impl Storage {
    pub fn open(
        authority: Authority,
        wal_path: impl AsRef<Path>,
        metrics: Arc<Metrics>,
        committee: &Committee,
    ) -> io::Result<(Self, RecoveredState)> {
        let wal_file = open_file_for_wal(wal_path)?;
        let (wal_writer, wal_reader) = walf(wal_file)?;
        let (reader, recovered) =
            BlockReader::open(authority, wal_reader, &wal_writer, metrics, committee);
        Ok((
            Self {
                wal_writer,
                reader,
                commits: None,
            },
            recovered,
        ))
    }

    /// Open an ephemeral [`Storage`] backed by an anonymous tempfile that is removed
    /// when the file handle is dropped.
    pub fn ephemeral(
        authority: Authority,
        metrics: Arc<Metrics>,
        committee: &Committee,
    ) -> (Self, RecoveredState) {
        let file = tempfile::tempfile().expect("Failed to create temp file");
        let (wal_writer, wal_reader) = walf(file).expect("Failed to open wal");
        let (reader, recovered) =
            BlockReader::open(authority, wal_reader, &wal_writer, metrics, committee);
        (
            Self {
                wal_writer,
                reader,
                commits: None,
            },
            recovered,
        )
    }

    /// Open a [`Storage`] that holds every block in memory and writes nothing to disk: its
    /// state does not survive a restart. Meant for the simulator, whose replicas share blocks.
    pub fn in_memory(
        authority: Authority,
        metrics: Arc<Metrics>,
        committee: &Committee,
    ) -> (Self, RecoveredState) {
        let (wal_writer, wal_reader) = wal::discarding();
        let (reader, recovered) =
            BlockReader::open(authority, wal_reader, &wal_writer, metrics, committee);
        (
            Self {
                wal_writer,
                reader,
                commits: Some(Vec::new()),
            },
            recovered,
        )
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn new_for_test(committee: &Committee) -> Self {
        let metrics = Metrics::new_for_test(committee.len());
        Self::ephemeral(Authority::default(), metrics, committee).0
    }

    pub(crate) fn write_payload(&mut self, payload: &[u8]) -> WalPosition {
        self.wal_writer
            .write(WAL_ENTRY_PAYLOAD, payload)
            .expect("Failed to write statements to wal")
    }

    pub fn write_commits(&mut self, commits: &[CommitData]) {
        let serialized = bincode::serialize(commits).expect("Commits serialization failed");
        self.wal_writer
            .write(WAL_ENTRY_COMMIT, &serialized)
            .expect("Write to wal has failed");
        if let Some(kept) = &mut self.commits {
            kept.push(serialized);
        }
    }

    pub(crate) fn sync(&mut self) {
        self.wal_writer.sync().expect("Wal sync failed");
    }

    pub(crate) fn syncer(&self) -> WalSyncer {
        self.wal_writer
            .syncer()
            .expect("Failed to create wal syncer")
    }

    pub fn block_reader(&self) -> &BlockReader {
        &self.reader
    }

    /// Stream every committed sub-dag written to this storage so far, in order.
    /// Each `WAL_ENTRY_COMMIT` entry carries a `Vec<CommitData>` (one batch per commit
    /// flush), which this iterator flattens to a single `CommitData` stream.
    pub fn iter_commits(&self) -> Box<dyn Iterator<Item = CommitData> + '_> {
        fn batch(data: &[u8]) -> Vec<CommitData> {
            bincode::deserialize(data).expect("Failed to deserialize commit data from wal")
        }
        match &self.commits {
            Some(kept) => Box::new(kept.iter().flat_map(|data| batch(data))),
            None => Box::new(
                self.reader
                    .wal_reader()
                    .iter_until(&self.wal_writer)
                    .filter_map(|(_pos, (tag, data))| (tag == WAL_ENTRY_COMMIT).then_some(data))
                    .flat_map(|data| batch(&data)),
            ),
        }
    }

    pub(crate) fn insert_block(&mut self, block: Data<Block>) -> WalPosition {
        let pos = self
            .wal_writer
            .write(WAL_ENTRY_BLOCK, block.serialized_bytes())
            .expect("Writing to wal failed");
        self.reader.inc_block_store_entries();
        self.reader.write_inner().add_loaded(pos, block);
        pos
    }

    pub(crate) fn insert_own_block(&mut self, data: &OwnBlockData) {
        let block_pos = data.write_to_wal(&mut self.wal_writer);
        self.reader.inc_block_store_entries();
        self.reader
            .write_inner()
            .add_loaded(block_pos, data.block.clone());
    }
}

#[cfg(test)]
mod tests {
    use crate::{
        authority::Authority,
        block::{Block, data::Data},
        committee::Committee,
        crypto::{BLOCK_DIGEST_SIZE, BlockDigest},
        storage::{Storage, block_store::CommitData},
    };

    #[test]
    fn second_own_block_at_a_round_keeps_the_first() {
        let committee = Committee::new_test(vec![1; 4]);
        let mut storage = Storage::new_for_test(&committee);
        let own = Authority::default();
        let first = Block::new_for_test(own, 1, vec![]);
        let mut digest = [0u8; BLOCK_DIGEST_SIZE];
        digest[BLOCK_DIGEST_SIZE - 1] = 1;
        let twin = Block::new_for_test(own, 1, vec![]).with_digest(BlockDigest::from(digest));
        let (first_reference, twin_reference) = (*first.reference(), *twin.reference());
        storage.insert_block(Data::new(first));
        storage.insert_block(Data::new(twin));
        let reader = storage.block_reader();
        assert!(reader.block_exists(twin_reference));
        let own_blocks = reader.get_own_blocks(0, 10);
        assert_eq!(own_blocks.len(), 1);
        assert_eq!(*own_blocks[0].reference(), first_reference);
    }

    #[test]
    fn storage_in_memory_keeps_blocks_through_cleanup_and_commits() {
        let committee = Committee::new_test(vec![1; 4]);
        let metrics = crate::metrics::Metrics::new_for_test(committee.len());
        let (mut storage, _) = Storage::in_memory(Authority::default(), metrics, &committee);
        let blocks: Vec<_> = (1..=3)
            .map(|round| Data::new(Block::new_for_test(Authority::new(1), round, vec![])))
            .collect();
        for block in &blocks {
            storage.insert_block(block.clone());
        }
        // A WAL-backed store would unload these and read them back; this one keeps them.
        storage.block_reader().cleanup(3);
        for block in &blocks {
            let held = storage.block_reader().get_block(*block.reference());
            assert_eq!(
                held.as_ref().map(|b| b.reference()),
                Some(block.reference())
            );
        }
        let batch = CommitData::new_for_test(&[(0, 1), (1, 2)]);
        storage.write_commits(&batch);
        let commits: Vec<_> = storage.iter_commits().collect();
        assert_eq!(commits.len(), batch.len());
        assert_eq!(commits[1].leader, batch[1].leader);
    }

    #[test]
    fn iter_commits_yields_every_batch_in_order() {
        let committee = Committee::new_test(vec![1; 4]);
        let mut storage = Storage::new_for_test(&committee);

        let batch_one = CommitData::new_for_test(&[(0, 1), (1, 2)]);
        let batch_two = CommitData::new_for_test(&[(2, 3)]);
        let batch_three = CommitData::new_for_test(&[(3, 4), (0, 5)]);

        storage.write_commits(&batch_one);
        storage.write_commits(&batch_two);
        storage.write_commits(&batch_three);

        let expected: Vec<_> = batch_one
            .iter()
            .chain(&batch_two)
            .chain(&batch_three)
            .collect();
        let actual: Vec<_> = storage.iter_commits().collect();

        assert_eq!(actual.len(), expected.len());
        for (got, want) in actual.iter().zip(expected.iter()) {
            assert_eq!(got.leader, want.leader);
            assert_eq!(got.sub_dag, want.sub_dag);
        }
    }

    #[test]
    fn iter_commits_is_empty_for_fresh_storage() {
        let committee = Committee::new_test(vec![1; 4]);
        let storage = Storage::new_for_test(&committee);
        assert_eq!(storage.iter_commits().count(), 0);
    }
}
