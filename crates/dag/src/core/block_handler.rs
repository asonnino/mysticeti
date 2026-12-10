// Copyright (c) Mysten Labs, Inc.
// SPDX-License-Identifier: Apache-2.0

use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
    time::Duration,
};

use parking_lot::Mutex;
use tokio::sync::mpsc;

use crate::{
    block::{
        Block, BlockReference, GENESIS_ROUND,
        transaction::{Transaction, TransactionLocator},
    },
    consensus::{CommittedSubDag, Linearizer},
    context::Ctx,
    data::Data,
    metrics::{BlockKind, Metrics},
    storage::BlockReader,
};

pub struct RealBlockHandler<C: Ctx> {
    pub transaction_time: Arc<Mutex<HashMap<TransactionLocator, C::Instant>>>,
    metrics: Arc<Metrics>,
    receiver: mpsc::Receiver<Vec<Transaction>>,
    pending_transactions: usize,
}

/// The max number of transactions per block.
// todo - This value should be in bytes because it is capped by the wal entry size.
pub const SOFT_MAX_PROPOSED_PER_BLOCK: usize = 20 * 1000;

impl<C: Ctx> RealBlockHandler<C> {
    pub fn new(metrics: Arc<Metrics>) -> (Self, mpsc::Sender<Vec<Transaction>>) {
        let (sender, receiver) = mpsc::channel(1024);
        let this = Self {
            transaction_time: Default::default(),
            metrics,
            receiver,
            pending_transactions: 0,
        };
        (this, sender)
    }

    /// Seeds the count with the unproposed transactions recovered from the WAL.
    pub(super) fn recover_pending_transactions(&mut self, count: usize) {
        self.pending_transactions = count;
    }

    /// Counts the transactions of an excluded own block, queued to be proposed again.
    pub(super) fn requeue_transactions(&mut self, count: usize) {
        self.pending_transactions += count;
    }

    fn receive_with_limit(&mut self) -> Option<Vec<Transaction>> {
        if self.pending_transactions >= SOFT_MAX_PROPOSED_PER_BLOCK {
            return None;
        }
        let received = self.receiver.try_recv().ok()?;
        self.pending_transactions += received.len();
        Some(received)
    }

    pub fn handle_blocks(&mut self, require_response: bool) -> Vec<Transaction> {
        let _timer = self
            .metrics
            .utilization_timer("BlockHandler::handle_blocks");
        let mut response = vec![];
        if require_response {
            while let Some(data) = self.receive_with_limit() {
                response.extend(data);
            }
        }
        response
    }

    pub fn handle_proposal(&mut self, block: &Data<Block>) {
        let mut transaction_time = self.transaction_time.lock();
        let mut count = 0usize;
        for (locator, _) in block.located_transactions() {
            transaction_time.insert(locator, C::now());
            count += 1;
        }
        self.pending_transactions -= count;
    }

    pub fn cleanup(&self) {
        let _timer = self.metrics.block_handler_cleanup_utilization_timer();
        let mut l = self.transaction_time.lock();
        l.retain(|_k, v| C::elapsed(v) < Duration::from_secs(10));
    }
}

pub struct CommitHandler<C: Ctx> {
    commit_interpreter: Linearizer,
    committed_leaders: Vec<BlockReference>,
    start_time: C::Instant,
    transaction_time: Arc<Mutex<HashMap<TransactionLocator, C::Instant>>>,
    metrics: Arc<Metrics>,
}

impl<C: Ctx> CommitHandler<C> {
    pub fn new(
        transaction_time: Arc<Mutex<HashMap<TransactionLocator, C::Instant>>>,
        metrics: Arc<Metrics>,
    ) -> Self {
        Self {
            commit_interpreter: Linearizer::new(),
            committed_leaders: vec![],
            start_time: C::now(),
            transaction_time,
            metrics,
        }
    }

    /// Output committed leaders by the K-partial rule (see [`Linearizer::set_kpartial`]).
    pub fn set_kpartial(
        &mut self,
        depth: u64,
        output: u64,
        validity: crate::committee::Stake,
        committee: Arc<crate::committee::Committee>,
    ) {
        self.commit_interpreter
            .set_kpartial(depth, output, validity, committee);
    }

    pub fn committed_leaders(&self) -> &[BlockReference] {
        &self.committed_leaders
    }

    fn update_metrics(
        &self,
        block_creation: Option<&C::Instant>,
        current_timestamp: Duration,
        transaction: &Transaction,
    ) {
        if let Some(instant) = block_creation {
            let latency = C::elapsed(instant);
            self.metrics.observe_transaction_committed_latency(latency);
            self.metrics
                .observe_inter_block_latency_s(latency.as_secs_f64());
        }

        let Some(tx_submission_timestamp) = transaction.extract_timestamp() else {
            tracing::warn!("Failed to extract timestamp from transaction");
            return;
        };
        let latency = current_timestamp.saturating_sub(tx_submission_timestamp);
        self.metrics
            .observe_transaction_latency_s(latency.as_secs_f64());
    }

    /// Advance `benchmark_duration` to the seconds elapsed since this handler started.
    fn update_benchmark_duration(&self) {
        let time_from_start = C::elapsed(&self.start_time);
        let benchmark_duration = self.metrics.benchmark_duration_secs();
        if let Some(delta) = time_from_start.as_secs().checked_sub(benchmark_duration) {
            self.metrics.inc_benchmark_duration_by(delta);
        }
    }

    pub fn handle_commit(
        &mut self,
        block_reader: &BlockReader,
        committed_leaders: Vec<Data<Block>>,
    ) -> Vec<CommittedSubDag> {
        let current_timestamp = C::timestamp_utc();

        let committed = self
            .commit_interpreter
            .handle_commit(block_reader, committed_leaders);
        let transaction_time = self.transaction_time.lock();
        let mut committed_transactions = false;
        for commit in &committed {
            self.committed_leaders.push(commit.anchor);
            for block in &commit.blocks {
                // Genesis blocks carry a zero timestamp and would poison the sums.
                if block.round() != GENESIS_ROUND {
                    let kind = if *block.reference() == commit.anchor {
                        BlockKind::Leader
                    } else {
                        BlockKind::NonLeader
                    };
                    let latency = current_timestamp.saturating_sub(block.timestamp());
                    self.metrics
                        .observe_block_latency_s(kind, latency.as_secs_f64());
                }
                for (locator, transaction) in block.located_transactions() {
                    committed_transactions = true;
                    self.update_metrics(
                        transaction_time.get(&locator),
                        current_timestamp,
                        transaction,
                    );
                }
            }
        }
        // The benchmark clock only advances while transactions commit; once per batch
        // is enough at its one-second granularity.
        if committed_transactions {
            self.update_benchmark_duration();
        }
        committed
    }

    pub fn recover_committed(&mut self, committed: HashSet<BlockReference>) {
        assert!(self.commit_interpreter.committed.is_empty());
        self.commit_interpreter.committed = committed;
    }
}
