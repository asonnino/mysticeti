// Copyright (c) Mysten Labs, Inc.
// SPDX-License-Identifier: Apache-2.0

// Single source of truth for Prometheus metric names and label identifiers used by this crate.
// Producers (`CoarseMetrics::new`, observation setters) and consumers (`MetricsSnapshot`,
// `RunResult`) both reference these constants so a rename is a one-line diff and typos become
// compile errors.

// Metric names.
pub const BENCHMARK_DURATION: &str = "benchmark_duration";
pub const LATENCY_S: &str = "latency_s";
pub const LATENCY_SQUARED_S: &str = "latency_squared_s";
pub const INTER_BLOCK_LATENCY_S: &str = "inter_block_latency_s";
pub const BLOCK_LATENCY_S: &str = "block_latency_s";
pub const BLOCK_LATENCY_SQUARED_S: &str = "block_latency_squared_s";
pub const COMMITTED_LEADERS_TOTAL: &str = "committed_leaders_total";
pub const LEADER_TIMEOUT_TOTAL: &str = "leader_timeout_total";
pub const EXCLUDED_BLOCKS_TOTAL: &str = "excluded_blocks_total";
pub const DECODED_FRAGMENTS_TOTAL: &str = "decoded_fragments_total";
pub const UDP_PACKETS_TOTAL: &str = "udp_packets_total";
pub const REPROPOSED_TRANSACTIONS_TOTAL: &str = "reproposed_transactions_total";
pub const SUBMITTED_TRANSACTIONS: &str = "submitted_transactions";
pub const MISSING_BLOCKS: &str = "missing_blocks";
pub const BLOCK_SYNC_REQUESTS_SENT: &str = "block_sync_requests_sent";
pub const BLOCK_SYNC_REQUESTS_RECEIVED: &str = "block_sync_requests_received";
pub const MESSAGES_SENT_TOTAL: &str = "messages_sent_total";
pub const MESSAGE_BYTES_SENT_TOTAL: &str = "message_bytes_sent_total";
pub const BLOCK_STORE_LOADED_BLOCKS: &str = "block_store_loaded_blocks";
pub const BLOCK_STORE_UNLOADED_BLOCKS: &str = "block_store_unloaded_blocks";
pub const BLOCK_STORE_ENTRIES: &str = "block_store_entries";
pub const BLOCK_STORE_CLEANUP_UTIL: &str = "block_store_cleanup_util";
pub const BLOCK_HANDLER_CLEANUP_UTIL: &str = "block_handler_cleanup_util";
pub const CORE_LOCK_UTIL: &str = "core_lock_util";
pub const CORE_LOCK_ENQUEUED: &str = "core_lock_enqueued";
pub const CORE_LOCK_DEQUEUED: &str = "core_lock_dequeued";
pub const WAL_MAPPINGS: &str = "wal_mappings";
pub const UTILIZATION_TIMER: &str = "utilization_timer";
pub const GLOBAL_IN_MEMORY_BLOCKS: &str = "global_in_memory_blocks";
pub const GLOBAL_IN_MEMORY_BLOCKS_BYTES: &str = "global_in_memory_blocks_bytes";

// Label keys.
pub const LABEL_AUTHORITY: &str = "authority";
pub const LABEL_COMMIT_TYPE: &str = "commit_type";
pub const LABEL_FULFILLED: &str = "fulfilled";
pub const LABEL_PROC: &str = "proc";
pub const LABEL_KIND: &str = "kind";

// Values for the `commit_type` label on `committed_leaders_total`. Single-path protocols only
// ever emit `slow-commit` and `indirect-commit-certificate`.
pub const COMMIT_TYPE_FAST_COMMIT: &str = "fast-commit";
pub const COMMIT_TYPE_SLOW_COMMIT: &str = "slow-commit";
pub const COMMIT_TYPE_INDIRECT_COMMIT_CERTIFICATE: &str = "indirect-commit-certificate";
pub const COMMIT_TYPE_INDIRECT_COMMIT_WEAK: &str = "indirect-commit-weak";
pub const COMMIT_TYPE_DIRECT_SKIP: &str = "direct-skip";
pub const COMMIT_TYPE_INDIRECT_SKIP: &str = "indirect-skip";

/// Outcome of a block sync request from a peer, recorded in the `fulfilled` Prometheus label on
/// `block_sync_requests_received`. `Found` = we had the block and served it; `Missing` = we did
/// not and returned `BlockNotFound`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SyncRequestFulfilled {
    Found,
    Missing,
}

impl SyncRequestFulfilled {
    /// Canonical string used in the Prometheus `fulfilled` label.
    pub fn as_label(&self) -> &'static str {
        match self {
            Self::Found => "found",
            Self::Missing => "missing",
        }
    }
}

impl From<bool> for SyncRequestFulfilled {
    fn from(found: bool) -> Self {
        if found { Self::Found } else { Self::Missing }
    }
}

/// Why a message was sent, recorded in the `kind` label of `messages_sent_total` and
/// `message_bytes_sent_total`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MessageKind {
    /// A subscription to a peer's own blocks.
    Subscribe,
    /// One of the sender's own blocks, streamed to a subscriber.
    Push,
    /// A block of another author, streamed to a peer that lacks it.
    Relay,
    /// A request for blocks.
    Request,
    /// A request for the votes for claimed blocks (K-partial sparse design).
    RequestVotes,
    /// A requested block.
    Response,
    /// The requested blocks the sender does not hold.
    NotFound,
    /// Coded symbols.
    Symbol,
}

impl MessageKind {
    pub const ALL: [Self; 8] = [
        Self::Subscribe,
        Self::Push,
        Self::Relay,
        Self::Request,
        Self::RequestVotes,
        Self::Response,
        Self::NotFound,
        Self::Symbol,
    ];

    /// Canonical string used in the Prometheus `kind` label.
    pub fn as_label(&self) -> &'static str {
        match self {
            Self::Subscribe => "subscribe",
            Self::Push => "push",
            Self::Relay => "relay",
            Self::Request => "request",
            Self::RequestVotes => "request-votes",
            Self::Response => "response",
            Self::NotFound => "not-found",
            Self::Symbol => "symbol",
        }
    }
}

/// Role of a committed block, recorded in the `kind` label on `block_latency_s`: the
/// sub-dag's leader (the quantity the protocol bounds) or any other block it commits.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BlockKind {
    Leader,
    NonLeader,
}

impl BlockKind {
    /// Canonical string used in the Prometheus `kind` label.
    pub fn as_label(&self) -> &'static str {
        match self {
            Self::Leader => "leader",
            Self::NonLeader => "non-leader",
        }
    }
}
