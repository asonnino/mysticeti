---
name: project-exact-replay-dp
description: Steelhead exact-delay DP and support-table classification in replay.rs; bit-identity guard, perf, latent limits
metadata:
  type: project
---

Branch `steelhead-exact-replay` (2026-12-15) replaced the averaged 3-pass replay score with
`expected_delay`, a fixed-point (ONE = 2^63) port of steelhead-paper `scripts/replay-check/exact_dp.py`.
Indirect threshold switched from certificate_quorum to anchor_link_size (merged path only differs;
Mysticeti non-merged has anchor_link_size = 1, equivalent to the old "any carrier" rule).

A follow-up perf commit classifies the window once (`classify_window` → `RoundClasses`, read by
`slots()` per period) on one first-seen `SupportTable` per target round for all authors, instead of
a per-author HashMap support map per candidate and period. Scores are bit-identical.

**Why it matters:** `choose_period` runs synchronously in committer.rs try_commit at each interval
boundary. n50 update: i128 576 → 36 ms, i512 2.50 s → 167 ms (healthy) / 209 ms (starved);
committer_incremental n50-i128 3.20 → 2.06 s. CGU unpinned, see [[feedback-codegen-units-benchmarks]].

**How to apply:**
- Bit-identity guard: test `window_classes_match_the_reference` compares slots and scores against a
  verbatim `reference` module (old support_map classification + old expected_delay) on random
  equivocating DAGs. Any change to classification or the DP must keep it passing unchanged.
- Starved windows never hit the table's early stop (an unsupported present author), so they cost
  the full blocks × links × n merge; still ~10x faster than the HashMap path.
- DP state is u32 with 2 bits per look-ahead round (asserted <= 7); scratch is 2^(2w+1). Safe
  because Steelhead async wave lengths are <= 5 (protocol.rs steelhead validation).
- `Link` packs author and round offset as u16 (committee < 65536, window span <= 512).
- Brute-force test is exact at n=4 with canary 0/1 (dyadic weights), within 2^24 otherwise.
