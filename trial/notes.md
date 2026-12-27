# Engineering Notes — `stream-temporal-rules-recovery-22618`

## Changes Made
Implemented all five required streaming features inside `starter/engine.py` (pure Python 3.9+ standard library only, preserving all public types/functions and CLI behavior):

1. **Event-Time Versioned Rule-Table Temporal Join & Buffering**
   - Stored per-key rule history in `rule_table: Dict[str, List[RuleVersion]]` sorted ascending by `(effective_event_ts, version_seq)` via Python 3.9-compatible binary search.
   - Deduplicated `initial_rules` by `(rule_key, effective_event_ts, version_seq)` (keeping first occurrence, without incrementing `rule_updates_applied` or `duplicate_rules_skipped`), while seeding `seen_rule_ids`.
   - Buffered events arriving when `effective_watermark is None` or `event_ts > effective_watermark` and drained all events with `event_ts <= effective_watermark` in strict `(event_ts, event_id)` order upon watermark advancement.
   - Added `_scale_amount()` using exact integer/decimal `ROUND_HALF_UP` arithmetic (away from zero on exact halves, zero float53 precision loss even for integers exceeding `10**28`, with `localcontext` fallback for extreme negative exponents `< -2000`).

2. **Multi-Input Watermark Alignment, Idle Channels & Allowed Lateness**
   - Tracked monotonic per-channel watermarks, per-channel offsets (`Optional[int]`, monotonic `max`), and `channel_idle` flags across all channels (`data_partitions + [rule_channel]`).
   - Recomputed `effective_watermark` as the monotonic maximum of `min(watermark[c] for c in active)` whenever all active channels have non-`None` watermarks; never decreases or resets to `None`.
   - Reactivated idle channels on any executed `event`, `rule_update`, or `watermark` step (including replayed duplicates, so full-prefix replay after `idle` -> `event` preserves identical active/idle state and watermark progression).
   - Handled allowed lateness `[W - L, W]`, `was_allowed_late = (event_ts < W)` (counting dropped allowed-late events), `late_side_output`, `late_rule_updates` (retaining rejected identities in `seen_rule_ids`), and full `seen_event_ids` / `seen_rule_ids` deduplication.

3. **Chandy-Lamport Asynchronous Barrier Alignment & Checkpointing**
   - Required all configured channels (regardless of idleness) to complete a checkpoint barrier.
   - Validated channel records immediately on arrival (preserving original `step_index`) before buffering records from already-aligned channels (including `event`, `rule_update`, `watermark`, `idle`, and `barrier` with `barrier_id > active_barrier_id`) in a FIFO `alignment_buffer`.
   - Ignored stale barriers (`<= last_completed_checkpoint_id`), lower-than-active barriers, and duplicate active barriers on aligned channels.
   - Supported `superseded_by_higher_barrier`, explicit `abort_checkpoint` (draining FIFO), atomic snapshot capture before draining, cascading buffered barriers during drain, and `state.in_flight_barrier` reporting at EOF.

4. **Crash & Exactly-Once Recovery**
   - Captured full deep-copied `_OperatorSnapshot` instances (including `rule_table`, `seen_rule_ids`, `event_buffer`, `seen_event_ids`, outputs, side outputs, watermarks, idle flags, offsets, and state-derived counters).
   - On `crash`, aborted any active barrier (`crash_before_alignment`), discarded `alignment_buffer` without draining, rolled back to the latest completed checkpoint (or clean initial snapshot with `initial_rules` and `restored_checkpoint_id: null`), and set `crashed = True`.
   - On `recover`, restored a fresh copy of the snapshot (safe across repeated crashes), cleared `crashed`, and logged recovery metadata while preserving run-lifecycle logs and counters (`duplicate_events_skipped`, `duplicate_rules_skipped`, `completed_checkpoints`, `aborted_checkpoints`, `recoveries_count`).

5. **Safe Rule-Version Garbage Collection**
   - Pruned rule versions strictly older than the single highest `(effective_event_ts, version_seq)` anchor at or below `effective_watermark - allowed_lateness` (retaining tombstone anchors) after effective watermark advances (post-buffer drain) and newly applied `rule_update` steps.
   - Persisted `seen_rule_ids` and `pruned_rule_versions` across checkpoints without ever pruning `seen_rule_ids`.

## Verification
- `starter/test_base.py`: baseline suite and CLI smoke test against `starter/sample.json`.
- `starter/test.py`: targeted tests covering temporal joins, tombstones, exact decimal scaling, idle watermarks, allowed lateness, Chandy-Lamport alignment/supersession/abort, crash recovery and replay determinism, rule GC, structured error codes, and deterministic randomized fuzzing for GC equivalence and crash-replay identity.
