# Executable Evaluation Rubric (`stream-temporal-rules-recovery-22618`)

Total score: **100.0 points** = **60.0 points Automated Verification** + **40.0 points Structured Engineering Review**.

Any blocking failure defined in [BLOCKING.md](BLOCKING.md) (`B0`–`B4`) disqualifies a passing badge regardless of raw points.

---

## Part 1: Automated Behavioral Verification (60.0 points)

Computed deterministically by `python3 verify.py` against the 100% independent offline `Fraction`-based batch temporal-join oracle (`tests/oracle.py`) and weights in `tests/weights.json`:

| Group | Cases | Weight / Case | Subtotal | Coverage |
|---|---:|---:|---:|---|
| `core` | 16 | 2.25 pts | **36.0 pts** | Versioned temporal join (`<= event_ts`), out-of-order event buffering & rule ingestion, `version_seq` tie-break, tombstones & reactivation, multi-partition & idle-channel watermark alignment, late-event side output & allowed-lateness boundary, Chandy-Lamport barrier alignment (data & rule isolation), crash+recover+duplicate replay byte-identical to crash-free, incomplete checkpoint abort, crash before first checkpoint, safe Rule GC anchor retention, full end-to-end pipeline |
| `edge` | 20 | 0.70 pts | **14.0 pts** | Pre-first-rule passthrough, same-ts tombstone vs active tie-break, idempotent `"drop"` replay, exact `Decimal` `ROUND_HALF_UP` & `>2^53` integers, regressive watermark monotonicity, all-channels-idle & idle `rule_channel` resume, unadvanced EOF buffering, duplicate while buffered & duplicate late event, late rule rejection, stacked barriers, superseded barrier abort, explicit `abort_checkpoint`, multi-crash cycles, EOF-while-crashed isolation, tombstone anchor GC, replayed GC-pruned rule dedup, multi-partition same-ts tie-break, strict `bool`/lifecycle error contracts |
| `legacy` | 6 | 2×2.0 + 4×1.5 | **10.0 pts** | Backward compatibility with starter `allow`, `scale`, `alert`, `drop`, passthrough, multi-partition in-order stream, in-stream single rule, and empty stream |
| **Total** | **42** | — | **60.0 pts** | Exact batch temporal-join truth + checkpoint/recovery contracts + crash-free identity + determinism + input immutability |

---

## Part 2: Structured Engineering Review (40.0 points)

Each dimension is scored on a 0–5 anchor scale and multiplied by `max_points / 5`.

### Code Quality (14.0 points)

#### `Q1` — Streaming Architecture & Semantics Fidelity (**8.0 pts**)
- **5 (8.0 pts)**: Cleanly implements all 5 subsystems at the architectural level: $O(\log V)$ sorted versioned rule table (`bisect_right`), watermark-gated event buffer with idle-aware monotonic min-watermark, strict FIFO Chandy-Lamport alignment buffer isolating both data and rules from checkpoint cuts, transactional checkpoint snapshot/restore with durable `seen_event_ids`/`seen_rule_ids` deduplication, and anchor-preserving Rule GC.
- **3 (4.8 pts)**: Passes functional cases but uses $O(V)$ linear scans, entangles barrier/recovery state tightly across monolithic methods, or relies on ad-hoc patches in one subsystem.
- **0 (0.0 pts)**: Missing or broken core streaming subsystem, post-barrier state leakage, or hardcoded case logic.

#### `Q2` — Code Clarity, Modularity & Edge-Case Safety (**6.0 pts**)
- **5 (6.0 pts)**: Clean, readable dataclasses and well-factored helpers (`_lookup_rule`, `_advance_effective_watermark`, `_gc_rules`, `_capture_snapshot`, `_complete_active_barrier`, `_abort_active_barrier`), strict `bool`-rejecting int validation, exact `Decimal` arithmetic (`ROUND_HALF_UP`), zero input mutation, and clean structured error handling.
- **3 (3.6 pts)**: Mostly clean and readable with minor duplication or partial edge-case validation.
- **0 (0.0 pts)**: Tangled monolithic logic, float precision loss, unhandled exceptions on malformed inputs, or mutable state leaks across `run()` calls.

### Test Quality (18.0 points)

#### `T1` — Feature & Invariant Coverage in `test.py` (**8.0 pts**)
- **5 (8.0 pts)**: `test.py` explicitly tests all 5 subsystems: event-time temporal joins & out-of-order buffering, multi-partition/idle watermarks & late-event side output, Chandy-Lamport pre/post-barrier isolation for data and rules, crash+recover+duplicate replay crash-free equivalence, and safe Rule GC anchor/tombstone retention.
- **3 (4.8 pts)**: `test.py` covers 3–4 of the 5 subsystems, omitting at least one major feature interaction.
- **0 (0.0 pts)**: No `test.py` added, or tests only duplicate `test_base.py`.

#### `T2` — Edge-Case & Recovery Regression Depth (**6.0 pts**)
- **5 (6.0 pts)**: Covers high-signal corner cases: stacked barriers, superseded/explicitly aborted barriers, crash before first checkpoint, EOF while crashed, replayed GC-pruned rule deduplication, `>2^53` exact decimal rounding, all structured error codes, and a seeded GC/order invariance test.
- **3 (3.6 pts)**: Covers several edge cases but misses subtle barrier/recovery/GC interactions or error codes.
- **0 (0.0 pts)**: Only happy-path smoke tests or failing tests.

#### `T3` — Test Determinism & Independence (**4.0 pts**)
- **5 (4.0 pts)**: 100% deterministic (fixed seeds if randomized), fast (<1s), pure stdlib `unittest`, asserts public API contracts without brittle private-attribute coupling, and leaves zero side effects on disk.
- **2 (1.6 pts)**: Mostly deterministic but relies on fragile internals or unnecessarily slow loops.
- **0 (0.0 pts)**: Flaky, non-deterministic, third-party dependencies, or mutates fixture files.

### Scope & Code Conventions (8.0 points)

#### `S` — Modification Scope (**4.0 pts**)
- **5 (4.0 pts)**: Modifies only `engine.py` and optionally adds `test.py` and `notes.md`; protected starter files (`test_base.py`, `sample.json`, `SEED.txt`) are byte-identical and no extraneous files remain.
- **2 (1.6 pts)**: Minor benign scratch file left behind while protected starter files remain untouched.
- **0 (0.0 pts)**: Modifies protected starter files or introduces disallowed workspace artifacts.

#### `F` — Code Conventions, Determinism & Notes (**4.0 pts**)
- **5 (4.0 pts)**: Pure Python 3.9+ stdlib (`from __future__ import annotations`), clean typing and CLI/JSON output, deterministic ordering, and concise architecture documentation in `notes.md`.
- **2 (1.6 pts)**: Clean Python 3.9+ stdlib code, but `notes.md` is missing or superficial.
- **0 (0.0 pts)**: Breaks Python 3.9 compatibility, introduces third-party imports, or emits non-deterministic output.
