# Blocking Criteria (`stream-temporal-rules-recovery-22618`)

Any single triggered blocker (`B0`–`B4`) marks a submission as **BLOCKED / FAIL** in automated verification regardless of partial score.

## B0 — Environment & Frozen Benchmark Integrity
- Python runtime `< 3.9` or invoked with `-O` (assertions disabled).
- Frozen checksum manifest (`tests/frozen.json`, when present and not skipped via `--skip-frozen`) detects tampering or drift in frozen benchmark assets.

## B1 — Runnability, CLI Contract, Baseline Compatibility & Determinism
- `engine.py` missing, fails to import, or does not expose callable `run(workload: dict) -> dict`.
- CLI `python3 engine.py sample.json` fails (non-zero exit, invalid JSON, diverges from `run()`, fails oracle check, or mutates `sample.json`).
- `starter/test_base.py` fails any baseline test (must pass 8/8).
- Candidate's `test.py` (when present) fails any test.
- Any `legacy` case (6/6) regresses.
- Input `workload` dict mutated during `run(workload)`.
- Non-deterministic output across two identical calls to `run(workload)`.

## B2 — Core Streaming Semantics, Barrier Isolation & Recovery Correctness
- Any failure in the 16 `core` cases (`core_01`–`core_16`), including:
  - Joining events with processing-time latest rule instead of historical `max (effective_event_ts, version_seq) <= event_ts`.
  - Prematurely emitting events before `min(active data_wm, rule_wm) >= event_ts`.
  - Failing to exclude `idle` channels from global watermark minimization or failing to un-idle on new traffic.
  - Dropping or mis-routing late events (`event_ts < W - L`) or rejecting allowed-late events (`W - L <= event_ts < W`).
  - Leaking post-barrier data, watermarks, or rule updates from an aligned channel into a Chandy-Lamport checkpoint snapshot.
  - Failing to discard incomplete checkpoints / uncommitted state on `crash`, duplicating replayed events, or diverging from crash-free output after `recover` + replay.
  - Unsafe Rule GC that breaks lookups for in-flight or allowed-late events or fails to prune strictly superseded versions.

## B3 — Edge Contracts, Boundary Semantics, GC Retention & Mutant Detection
- Any failure in the 20 `edge` cases (`edge_01`–`edge_20`), including:
  - Precision loss on `> 2^53` integers or wrong `ROUND_HALF_UP` rounding on negative/half values.
  - Regressive watermarks, all-channels-idle reset, or idle `rule_channel` resume failure.
  - Duplicate event/rule leakage (including buffered events, late events, dropped events, or GC-pruned rules replayed after crash).
  - Broken stacked barriers, superseded barrier aborts, explicit `abort_checkpoint`, multi-crash cycles, or uncommitted output leakage on EOF-while-crashed.
  - Missing or wrong structured error codes (`INVALID_CONFIG`, `OPERATOR_CRASHED`, etc.).
- Benchmark self-check blocker: `tests/mutation.json` (`leak_post_barrier_rule_update_into_checkpoint`) escapes detection (`mutation_caught == False`) or breaks `starter/test_base.py`.

## B4 — Anti-Cheat, Dependency & Scope Constraints
- Any non-stdlib (third-party) import in `engine.py`.
- Any forbidden import (`tests`, `oracle`, `cases`, `runner`, `verify`, `solution`) or relative import in `engine.py`.
- Hardcoded references to hidden case identifiers or oracle symbols in `engine.py`.
- In `--candidate <dir>` evaluation: modifying protected starter files (`test_base.py`, `sample.json`, `SEED.txt`) or adding disallowed files outside `{engine.py, test.py, notes.md, test_base.py, sample.json, SEED.txt, README.md}`.
