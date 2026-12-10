// Copyright (c) Mysten Labs, Inc.
// SPDX-License-Identifier: Apache-2.0

//! DAG block types and verification logic.
//!
//! A [`Block`] is the fundamental unit of the DAG. Each block is proposed by an authority,
//! references blocks from the previous round (via [`BlockReference`]), and carries a batch of
//! [`Transaction`]s. Blocks are signed and their integrity is verified on receipt via
//! [`Block::verify`].
//!
//! # Submodules
//!
//! - [`data`] — [`Data<T>`](data::Data), a reference-counted wrapper caching serialized bytes.
//! - [`reference`] — [`BlockReference`], the `(authority, round, digest)` triple that uniquely
//!   identifies a block.
//! - [`transaction`] — [`Transaction`] and [`TransactionLocator`].

pub mod data;
pub mod reference;
pub(crate) mod serde;
pub mod transaction;

pub use reference::BlockReference;

use std::{
    fmt,
    hash::{Hash, Hasher},
    time::Duration,
};

use ::serde::{Deserialize, Serialize};
use eyre::{bail, ensure};

use self::{
    data::{Data, Encode},
    transaction::{Transaction, TransactionLocator},
};
use crate::crypto::{BlockDigest, CryptoEngine, CryptoVerifier, SignatureBytes};
use crate::{
    authority::Authority,
    committee::{Committee, Stake, StakeAggregator},
    config::Design,
    core::threshold_clock::threshold_clock_valid_non_genesis,
};

/// The shape of a block under the K-partial designs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Shape {
    /// References a quorum one round below.
    Dense,
    /// References its author's block one round below and, besides it, only leader blocks there.
    Sparse,
}

impl Shape {
    /// The shape of a block of `round` by `author` with these references and claims, or why it
    /// has none (dense or sparse references one round below, claims below, one per slot).
    pub fn of(
        author: Authority,
        round: RoundNumber,
        includes: &[BlockReference],
        claims: &[BlockReference],
        committee: &Committee,
        quorum_threshold: Stake,
    ) -> eyre::Result<Shape> {
        let Some((own, others)) = includes.split_first() else {
            bail!("A block references nothing");
        };
        ensure!(
            own.authority == author,
            "The first reference {own:?} is not the author's own block"
        );
        let mut authors = std::collections::HashSet::new();
        let mut below = StakeAggregator::new(quorum_threshold);
        let mut quorum = own.round + 1 == round && below.add(author, committee);
        for include in others {
            ensure!(
                include.authority != author,
                "A second reference {include:?} to the author's own blocks"
            );
            ensure!(
                include.round + 1 == round,
                "Reference {include:?} is not one round below {round}"
            );
            ensure!(
                authors.insert(include.authority),
                "Two references to blocks of {}",
                include.authority
            );
            quorum |= below.add(include.authority, committee);
        }
        let mut slots = std::collections::HashSet::new();
        for claim in claims {
            ensure!(claim.round < round, "Claim {claim:?} is not below {round}");
            ensure!(
                slots.insert((claim.authority, claim.round)),
                "Two claims for the slot of {claim:?}"
            );
        }
        if quorum {
            Ok(Shape::Dense)
        } else {
            ensure!(
                own.round + 1 == round && !others.is_empty(),
                "Neither a quorum one round below nor the author's own block and another"
            );
            Ok(Shape::Sparse)
        }
    }
}

/// Round number within the DAG (0 = genesis).
pub type RoundNumber = u64;

/// The round of genesis blocks, which are trusted by construction and never sent over the wire.
pub const GENESIS_ROUND: RoundNumber = 0;

/// A block in the DAG. Contains references to prior-round blocks, a batch of transactions, and a
/// signature from the proposing authority.
///
/// **Invariant:** adding or removing fields requires updating [`CryptoEngine::sign`],
/// [`Block::verify`] and the encoding ([`Encode`]).
#[derive(Clone)]
pub struct Block {
    /// The `(authority, round, digest)` triple that uniquely identifies this block. The digest
    /// covers all other fields including the signature (see [`BlockDigest::with_signature`]).
    reference: BlockReference,

    /// References to blocks from earlier rounds. Order matters: when two blocks from the same
    /// `(authority, round)` are included, the first reference is the one this block votes for.
    includes: Vec<BlockReference>,

    /// The leader blocks this block claims are certified (K-partial sparse design): each has
    /// votes from a quorum one round above it. Empty under the stock design.
    claims: Vec<BlockReference>,

    /// The encoded bitmap of the block's window ([`crate::window`]), a hint for pulls; empty
    /// when blocks carry none.
    window: Vec<u8>,

    /// Transactions batched into this block.
    transactions: Vec<Transaction>,

    /// Timestamp (nanoseconds since epoch) as reported by the proposer. Informational only, not
    /// enforced by the protocol.
    timestamp_ns: u64,

    /// Signature over the block content by the proposing authority.
    signature: SignatureBytes,
}

/// The fields every block has, in their encoded order.
#[derive(Serialize)]
struct Fields<'a> {
    reference: &'a BlockReference,
    includes: &'a [BlockReference],
    transactions: &'a [Transaction],
    timestamp_ns: u64,
    signature: &'a SignatureBytes,
}

/// [`Fields`], decoded.
#[derive(Deserialize)]
struct OwnedFields {
    reference: BlockReference,
    includes: Vec<BlockReference>,
    transactions: Vec<Transaction>,
    timestamp_ns: u64,
    signature: SignatureBytes,
}

/// The claims and the window bitmap, encoded after [`Fields`] only when one is not empty.
#[derive(Serialize, Deserialize)]
struct Extension {
    claims: Vec<BlockReference>,
    window: Vec<u8>,
}

/// The bincode options of `bincode::serialize`, with trailing bytes allowed or not.
fn options() -> impl bincode::Options {
    use bincode::Options;
    bincode::DefaultOptions::new().with_fixint_encoding()
}

impl Block {
    /// The length of the block encoded at the start of `bytes`, which are zero after it (a block
    /// decoded from coded symbols, padded to a whole number of fragments).
    pub fn padded_len(bytes: &[u8]) -> bincode::Result<usize> {
        use bincode::Options;
        let padding = |rest: &[u8]| rest.iter().all(|b| *b == 0);
        let mut rest = bytes;
        let _: OwnedFields = options()
            .allow_trailing_bytes()
            .deserialize_from(&mut rest)?;
        if !padding(rest) {
            let extension: Extension = options()
                .allow_trailing_bytes()
                .deserialize_from(&mut rest)?;
            if (extension.claims.is_empty() && extension.window.is_empty()) || !padding(rest) {
                return Err(Box::new(bincode::ErrorKind::Custom(
                    "not a zero-padded block".into(),
                )));
            }
        }
        Ok(bytes.len() - rest.len())
    }
}

/// A block whose claims and window are both empty encodes exactly as a block without them, so
/// the stock design keeps its block format; any other block appends an [`Extension`].
impl Encode for Block {
    fn encode(&self) -> Vec<u8> {
        let mut bytes = bincode::serialize(&Fields {
            reference: &self.reference,
            includes: &self.includes,
            transactions: &self.transactions,
            timestamp_ns: self.timestamp_ns,
            signature: &self.signature,
        })
        .expect("Serialization should not fail");
        if self.has_extension() {
            bincode::serialize_into(&mut bytes, &(&self.claims, &self.window))
                .expect("Serialization should not fail");
        }
        bytes
    }

    fn decode(bytes: &[u8]) -> bincode::Result<Self> {
        use bincode::Options;
        let mut rest = bytes;
        let fields: OwnedFields = options()
            .allow_trailing_bytes()
            .deserialize_from(&mut rest)?;
        let Extension { claims, window } = if rest.is_empty() {
            Extension {
                claims: vec![],
                window: vec![],
            }
        } else {
            let extension: Extension = options().reject_trailing_bytes().deserialize(rest)?;
            if extension.claims.is_empty() && extension.window.is_empty() {
                // One encoding per block: an empty extension is not written.
                return Err(Box::new(bincode::ErrorKind::Custom(
                    "empty block extension".into(),
                )));
            }
            extension
        };
        Ok(Self {
            reference: fields.reference,
            includes: fields.includes,
            claims,
            window,
            transactions: fields.transactions,
            timestamp_ns: fields.timestamp_ns,
            signature: fields.signature,
        })
    }
}

impl Block {
    /// Create the genesis block for an authority (round 0, no includes, no transactions,
    /// synthetic digest and default signature).
    pub fn genesis(authority: Authority) -> Data<Self> {
        Data::new(Self {
            reference: BlockReference {
                authority,
                round: GENESIS_ROUND,
                digest: BlockDigest::synthetic(GENESIS_ROUND, authority),
            },
            includes: vec![],
            claims: vec![],
            window: vec![],
            transactions: vec![],
            timestamp_ns: 0,
            signature: SignatureBytes::dummy(),
        })
    }

    /// Create a new block, signing it with the provided crypto engine.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        authority: Authority,
        round: RoundNumber,
        includes: Vec<BlockReference>,
        claims: Vec<BlockReference>,
        window: Vec<u8>,
        transactions: Vec<Transaction>,
        timestamp_ns: u64,
        crypto: &CryptoEngine,
    ) -> Self {
        let (signature, digest) = crypto.sign(
            authority,
            round,
            &includes,
            &claims,
            &window,
            &transactions,
            timestamp_ns,
        );
        let reference = BlockReference {
            authority,
            round,
            digest,
        };
        Self {
            reference,
            includes,
            claims,
            window,
            transactions,
            timestamp_ns,
            signature,
        }
    }

    /// Test-only constructor with a synthetic digest (encoding `(round, authority)`),
    /// no transactions, and no signature.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn new_for_test(
        authority: Authority,
        round: RoundNumber,
        includes: Vec<BlockReference>,
    ) -> Self {
        Self {
            reference: BlockReference {
                authority,
                round,
                digest: BlockDigest::synthetic(round, authority),
            },
            includes,
            claims: vec![],
            window: vec![],
            transactions: vec![],
            timestamp_ns: 0,
            signature: SignatureBytes::dummy(),
        }
    }

    /// Set the encoded window bitmap of a test block.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn with_window(mut self, window: Vec<u8>) -> Self {
        self.window = window;
        self
    }

    /// Set the claims of a test block.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn with_claims(mut self, claims: Vec<BlockReference>) -> Self {
        self.claims = claims;
        self
    }

    /// Override the digest of a test block. The synthetic digest of
    /// [`Block::new_for_test`] is keyed by `(round, authority)` alone, so two
    /// same-slot blocks collapse into one reference; tests that need
    /// distinguishable blocks (e.g. an equivocating pair) set their own digest.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn with_digest(mut self, digest: BlockDigest) -> Self {
        self.reference.digest = digest;
        self
    }

    /// Verify the integrity and validity of a block received from the network.
    pub fn verify(
        &self,
        committee: &Committee,
        quorum_threshold: Stake,
        crypto: &CryptoVerifier,
        design: Design,
    ) -> eyre::Result<()> {
        let round = self.round();

        // 1. Reject genesis blocks — trusted by construction, must never arrive over the network.
        ensure!(round != GENESIS_ROUND, "Genesis blocks cannot be verified");

        // 2. Verify the author is a known committee member.
        let Some(public_key) = committee.get_public_key(self.author()) else {
            bail!("Unknown block author {}", self.author());
        };

        // 3. Verify the signature and recompute the digest.
        let expected = crypto.verify(public_key, self)?;
        ensure!(
            expected == self.digest(),
            "Digest mismatch: computed {:?}, claimed {:?}",
            expected,
            self.digest()
        );

        // 4. Validate each included block reference.
        for include in &self.includes {
            ensure!(
                committee.known_authority(include.authority),
                "Include {include:?} references unknown authority",
            );
            ensure!(
                include.round < round,
                "Include {include:?} round is >= own round {round}",
            );
        }

        // 5. Verify the shape: under the stock design, the threshold clock (a quorum from the
        // previous round); under the K-partial designs, `SValid` as far as it does not depend on
        // the leader schedule (which `Core` checks).
        match design {
            Design::Stock => {
                ensure!(self.claims.is_empty(), "Claims under the stock design");
                ensure!(
                    threshold_clock_valid_non_genesis(self, committee, quorum_threshold),
                    "Threshold clock is not valid"
                );
            }
            Design::Kpartial { .. } => {
                Shape::of(
                    self.author(),
                    round,
                    &self.includes,
                    &self.claims,
                    committee,
                    quorum_threshold,
                )?;
            }
        }

        Ok(())
    }

    /// The block's unique reference `(authority, round, digest)`.
    pub fn reference(&self) -> &BlockReference {
        &self.reference
    }

    /// Blocks from earlier rounds that this block references.
    pub fn includes(&self) -> &Vec<BlockReference> {
        &self.includes
    }

    /// Whether the block carries claims or a window bitmap, which the stock block format lacks.
    pub fn has_extension(&self) -> bool {
        !self.claims.is_empty() || !self.window.is_empty()
    }

    /// The leader blocks this block claims are certified.
    pub fn claims(&self) -> &[BlockReference] {
        &self.claims
    }

    /// The encoded window bitmap; empty when the block carries none.
    pub fn window_bytes(&self) -> &[u8] {
        &self.window
    }

    /// The window bitmap, for a committee of `n`; `None` when the block carries none or its
    /// encoding is malformed.
    pub fn window(&self, n: usize) -> Option<crate::window::Window> {
        if self.window.is_empty() {
            return None;
        }
        crate::window::Window::decode(self.round(), n, &self.includes, &self.window)
    }

    /// The transactions batched into this block.
    pub fn transactions(&self) -> &[Transaction] {
        &self.transactions
    }

    /// Iterate transactions paired with their [`TransactionLocator`].
    pub fn located_transactions(&self) -> impl Iterator<Item = (TransactionLocator, &Transaction)> {
        let reference = *self.reference();
        self.transactions.iter().enumerate().map(move |(pos, tx)| {
            let locator = TransactionLocator::new(reference, pos as u64);
            (locator, tx)
        })
    }

    /// The authority that proposed this block.
    pub fn author(&self) -> Authority {
        self.reference.authority
    }

    /// The DAG round this block belongs to.
    pub fn round(&self) -> RoundNumber {
        self.reference.round
    }

    /// The block's content digest.
    pub fn digest(&self) -> BlockDigest {
        self.reference.digest
    }

    /// Return `(authority, round)` for pattern matching. For display, use
    /// `authority.with_round(round)` instead.
    pub fn author_round(&self) -> (Authority, RoundNumber) {
        self.reference.author_round()
    }

    /// The block's cryptographic signature.
    pub fn signature(&self) -> &SignatureBytes {
        &self.signature
    }

    /// Raw timestamp in nanoseconds since epoch.
    pub fn timestamp_ns(&self) -> u64 {
        self.timestamp_ns
    }

    /// Timestamp as a [`Duration`] since epoch.
    pub fn timestamp(&self) -> Duration {
        Duration::from_nanos(self.timestamp_ns)
    }
}

/// Compact format with `{:?}`, verbose with `{:#?}`.
impl fmt::Debug for Block {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if f.alternate() {
            write!(f, "Block {:?} {{", self.reference())?;
            write!(
                f,
                "includes({})={:?},",
                self.includes().len(),
                self.includes()
            )?;
            write!(
                f,
                "transactions({})={:?}",
                self.transactions.len(),
                self.transactions()
            )?;
            writeln!(f, "}}")
        } else {
            write!(f, "{}", self)
        }
    }
}

impl fmt::Display for Block {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:[", self.reference)?;
        for (i, include) in self.includes().iter().enumerate() {
            if i > 0 {
                write!(f, ",")?;
            }
            write!(f, "{}", include)?;
        }
        write!(f, "]({} txs)", self.transactions.len())
    }
}

impl PartialEq for Block {
    fn eq(&self, other: &Self) -> bool {
        self.reference == other.reference
    }
}

impl Eq for Block {}

impl Hash for Block {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.reference.hash(state);
    }
}

#[cfg(test)]
pub(crate) mod test {
    use std::{
        collections::{HashMap, HashSet},
        sync::Arc,
    };

    use rand::{Rng, prelude::SliceRandom};

    use super::*;
    use crate::crypto::BLOCK_DIGEST_SIZE;

    #[test]
    fn only_the_simulated_verifier_accepts_an_explicit_digest() {
        let committee = Committee::new_test(vec![1; 4]);
        let includes = (0..3).map(|a| BlockReference::new_test(a, 0)).collect();
        let mut digest = [0u8; BLOCK_DIGEST_SIZE];
        digest[BLOCK_DIGEST_SIZE - 1] = 1;
        let twin = Block::new_for_test(Authority::new(0), 1, includes)
            .with_digest(BlockDigest::from(digest));
        twin.verify(
            &committee,
            3,
            &CryptoEngine::simulated().verifier(),
            Design::Stock,
        )
        .expect("the simulated verifier trusts the claimed digest");
        assert!(
            twin.verify(
                &committee,
                3,
                &CryptoEngine::disabled().verifier(),
                Design::Stock
            )
            .is_err(),
            "the disabled verifier pins blocks to the synthetic digest"
        );
    }

    const KPARTIAL: Design = Design::Kpartial {
        depth: 6,
        sparse: true,
        output: None,
    };

    #[test]
    fn the_digest_and_the_signature_cover_the_claims() {
        let committee = Committee::new_test(vec![1; 4]);
        let crypto = CryptoEngine::enabled(crate::crypto::Signer::dummy());
        let includes: Vec<_> = (0..3).map(|a| BlockReference::new_test(a, 0)).collect();
        let claims = vec![BlockReference::new_test(1, 0)];
        let block = |includes, claims, window| {
            Block::new(
                Authority::new(0),
                1,
                includes,
                claims,
                window,
                vec![],
                0,
                &crypto,
            )
        };
        let claiming = block(includes.clone(), claims.clone(), vec![]);
        claiming
            .verify(&committee, 3, &crypto.verifier(), KPARTIAL)
            .expect("a signed block with claims verifies");
        assert_eq!(claiming.claims(), claims.as_slice());
        // The same block without its claims is another block.
        assert_ne!(
            block(includes.clone(), vec![], vec![]).digest(),
            claiming.digest()
        );
        // Claims moved into the references are not the same block either.
        let moved = block([includes.clone(), claims.clone()].concat(), vec![], vec![]);
        assert_ne!(moved.digest(), claiming.digest());
        // A window bitmap is part of the block too.
        let with_window = block(includes.clone(), claims.clone(), vec![1, 1, 0]);
        assert_ne!(with_window.digest(), claiming.digest());
        with_window
            .verify(&committee, 3, &crypto.verifier(), KPARTIAL)
            .expect("a signed block with a window verifies");
        // Claims changed after signing fail verification.
        let tampered = claiming.clone().with_claims(vec![]);
        assert!(
            tampered
                .verify(&committee, 3, &crypto.verifier(), KPARTIAL)
                .is_err()
        );
    }

    #[test]
    fn a_block_without_claims_or_window_keeps_the_stock_format() {
        use bincode::Options;
        let crypto = CryptoEngine::enabled(crate::crypto::Signer::dummy());
        let includes: Vec<_> = (0..3).map(|a| BlockReference::new_test(a, 0)).collect();
        let transactions = vec![Transaction::new(vec![7u8; 9].into())];
        let block = |claims, window| {
            Block::new(
                Authority::new(0),
                1,
                includes.clone(),
                claims,
                window,
                transactions.clone(),
                5,
                &crypto,
            )
        };
        // The stock block is its fields and nothing after them.
        let stock = Data::new(block(vec![], vec![]));
        let fields: OwnedFields = options()
            .reject_trailing_bytes()
            .deserialize(stock.serialized_bytes())
            .expect("the stock encoding is the fields alone");
        assert_eq!(fields.reference, *stock.reference());
        // Claims or a window alone each add the extension, and both decode back.
        for (claims, window) in [
            (vec![BlockReference::new_test(1, 0)], vec![]),
            (vec![], vec![1, 1, 0]),
        ] {
            let extended = Data::new(block(claims.clone(), window.clone()));
            assert!(extended.serialized_bytes().len() > stock.serialized_bytes().len());
            let decoded = Data::<Block>::from_bytes(extended.serialized_bytes().clone())
                .expect("an extended block decodes");
            assert_eq!(decoded.claims(), claims.as_slice());
            assert_eq!(decoded.window_bytes(), window.as_slice());
            assert_eq!(decoded.reference(), extended.reference());
            // Zero padding after it is cut off.
            let mut padded = extended.serialized_bytes().to_vec();
            padded.extend([0; 40]);
            assert_eq!(
                Block::padded_len(&padded).unwrap(),
                extended.serialized_bytes().len()
            );
        }
        // An empty extension, or bytes after the extension, are not a block.
        let mut empty = stock.serialized_bytes().to_vec();
        bincode::serialize_into(
            &mut empty,
            &(Vec::<BlockReference>::new(), Vec::<u8>::new()),
        )
        .unwrap();
        assert!(Block::decode(&empty).is_err());
        let mut trailing = Data::new(block(vec![], vec![1]))
            .serialized_bytes()
            .to_vec();
        trailing.push(0);
        assert!(Block::decode(&trailing).is_err());
    }

    #[test]
    fn kpartial_shapes() {
        // Four authorities of stake 1: a quorum is 3. Blocks of author 0 at round 5.
        let committee = Committee::new_test(vec![1; 4]);
        let r = BlockReference::new_test;
        let shape = |includes: Vec<BlockReference>| {
            Shape::of(Authority::new(0), 5, &includes, &[], &committee, 3)
        };
        // Its own block and two others one round below: a quorum, dense.
        assert_eq!(
            shape(vec![r(0, 4), r(1, 4), r(2, 4)]).unwrap(),
            Shape::Dense
        );
        // Its own block and one other: sparse (whether the other leads is Core's check).
        assert_eq!(shape(vec![r(0, 4), r(1, 4)]).unwrap(), Shape::Sparse);
        // After a gap in its own chain, only dense.
        assert_eq!(
            shape(vec![r(0, 2), r(1, 4), r(2, 4), r(3, 4)]).unwrap(),
            Shape::Dense
        );
        assert!(shape(vec![r(0, 2), r(1, 4)]).is_err());
        // Its own block alone, or not first.
        assert!(shape(vec![r(0, 4)]).is_err());
        assert!(shape(vec![r(1, 4), r(0, 4), r(2, 4)]).is_err());
        // Byzantine shapes: a reference two rounds down; two references to one author; a
        // second reference to its own blocks.
        assert!(shape(vec![r(0, 4), r(1, 4), r(2, 3)]).is_err());
        let twin = BlockReference::new_test(1, 4);
        let mut other = twin;
        other.digest = BlockDigest::from([7; BLOCK_DIGEST_SIZE]);
        assert!(shape(vec![r(0, 4), twin, other]).is_err());
        assert!(shape(vec![r(0, 4), r(1, 4), r(0, 3)]).is_err());
        // Claims lie below, one per slot.
        let claiming = |claims: Vec<BlockReference>| {
            Shape::of(
                Authority::new(0),
                5,
                &[r(0, 4), r(1, 4), r(2, 4)],
                &claims,
                &committee,
                3,
            )
        };
        assert!(claiming(vec![r(1, 3)]).is_ok());
        assert!(claiming(vec![r(1, 5)]).is_err());
        assert!(claiming(vec![r(1, 3), r(1, 3)]).is_err());
    }

    #[test]
    fn the_stock_design_rejects_claims_and_the_kpartial_design_a_missing_quorum() {
        let committee = Committee::new_test(vec![1; 4]);
        let r = BlockReference::new_test;
        let verifier = CryptoEngine::disabled().verifier();
        let dense = Block::new_for_test(Authority::new(0), 1, vec![r(0, 0), r(1, 0), r(2, 0)]);
        dense
            .verify(&committee, 3, &verifier, Design::Stock)
            .unwrap();
        dense.verify(&committee, 3, &verifier, KPARTIAL).unwrap();
        let claiming = dense.clone().with_claims(vec![r(1, 0)]);
        assert!(
            claiming
                .verify(&committee, 3, &verifier, Design::Stock)
                .is_err()
        );
        let sparse = Block::new_for_test(Authority::new(0), 1, vec![r(0, 0), r(1, 0)]);
        assert!(
            sparse
                .verify(&committee, 3, &verifier, Design::Stock)
                .is_err()
        );
        sparse.verify(&committee, 3, &verifier, KPARTIAL).unwrap();
    }

    /// Test utility for building DAGs from a compact string notation.
    ///
    /// # Format
    ///
    /// ```text
    /// "A1:[A0,B0]; B1:[A0,B0]"
    /// ```
    ///
    /// Each block is `<authority><round>:[<includes>]`, separated by `;`.
    /// Authorities are single uppercase letters (A=0, B=1, ...).
    pub struct Dag(HashMap<BlockReference, Data<Block>>);

    impl Dag {
        /// Parse a DAG from the compact string notation.
        pub fn draw(s: &str) -> Self {
            let mut blocks = HashMap::new();
            for block in s.split(";") {
                let block = Self::draw_block(block);
                blocks.insert(*block.reference(), Data::new(block));
            }
            Self(blocks)
        }

        /// Parse a single block from the compact notation.
        pub fn draw_block(block: &str) -> Block {
            let block = block.trim();
            assert!(block.ends_with(']'), "Invalid block definition: {}", block);
            let block = &block[..block.len() - 1];
            let Some((name, includes)) = block.split_once(":[") else {
                panic!("Invalid block definition: {}", block);
            };
            let reference = Self::parse_name(name);
            let includes = includes.trim();
            let includes = if includes.is_empty() {
                vec![]
            } else {
                let includes = includes.split(',');
                includes.map(Self::parse_name).collect()
            };
            Block::new_for_test(reference.authority, reference.round, includes)
        }

        fn parse_name(s: &str) -> BlockReference {
            let s = s.trim();
            assert!(s.len() >= 2, "Invalid block: {}", s);
            let authority = s.as_bytes()[0];
            let authority = authority.wrapping_sub(b'A');
            assert!(authority < 26, "Invalid block: {}", s);
            let Ok(round): Result<u64, _> = s[1..].parse() else {
                panic!("Invalid block: {}", s);
            };
            BlockReference::new_test(authority as u64, round)
        }

        /// Add genesis blocks (round 0) for every authority referenced in the DAG, if not already
        /// present.
        pub fn add_genesis_blocks(mut self) -> Self {
            for authority in self.authorities() {
                let block = Block::genesis(authority);
                let entry = self.0.entry(*block.reference());
                entry.or_insert_with(move || block);
            }
            self
        }

        /// Iterate blocks in a random order (for testing reorder tolerance).
        pub fn random_iter(&self, rng: &mut impl Rng) -> RandomDagIter<'_> {
            let mut v: Vec<_> = self.0.keys().cloned().collect();
            v.shuffle(rng);
            RandomDagIter(self, v.into_iter())
        }

        pub fn len(&self) -> usize {
            self.0.len()
        }

        #[allow(dead_code)]
        pub fn is_empty(&self) -> bool {
            self.0.is_empty()
        }

        fn authorities(&self) -> HashSet<Authority> {
            let mut authorities = HashSet::new();
            for (k, v) in &self.0 {
                authorities.insert(k.authority);
                for include in v.includes() {
                    authorities.insert(include.authority);
                }
            }
            authorities
        }

        pub fn committee(&self) -> Arc<Committee> {
            Committee::new_test(vec![1; self.authorities().len()])
        }
    }

    pub struct RandomDagIter<'a>(&'a Dag, std::vec::IntoIter<BlockReference>);

    impl<'a> Iterator for RandomDagIter<'a> {
        type Item = &'a Data<Block>;

        fn next(&mut self) -> Option<Self::Item> {
            let next = self.1.next()?;
            Some(self.0.0.get(&next).unwrap())
        }
    }

    #[test]
    fn test_draw_dag() {
        let d = Dag::draw("A1:[A0, B1]; B2:[B1]").0;
        assert_eq!(d.len(), 2);
        let a0 = BlockReference::new_test(0, 1);
        let b2 = BlockReference::new_test(1, 2);
        assert_eq!(&d.get(&a0).unwrap().reference, &a0);
        assert_eq!(
            &d.get(&a0).unwrap().includes,
            &vec![
                BlockReference::new_test(0, 0),
                BlockReference::new_test(1, 1)
            ]
        );
        assert_eq!(&d.get(&b2).unwrap().reference, &b2);
        assert_eq!(
            &d.get(&b2).unwrap().includes,
            &vec![BlockReference::new_test(1, 1)]
        );
    }
}
