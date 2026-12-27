# Event-Time Streaming Engine: Versioned Rule-Table Temporal Join, Watermark Alignment & Chandy-Lamport Exactly-Once Recovery

- **Benchmark ID**: `stream-temporal-rules-recovery-22618`
- **Order**: `#22618` (流处理引擎 · Feature Implementation · 专家)
- **Language / Runtime**: Pure Python 3.9+ standard library only (`from __future__ import annotations`, zero third-party dependencies, do not run with `-O`)

## Objective

Extend `engine.py` in your workspace so the multi-partition event-stream processor implements five production-grade event-time streaming features while maintaining full backward compatibility with `starter/test_base.py` and the CLI/API contract (`python3 engine.py <workload.json>` and `run(workload: dict) -> dict`):

1. **Event-Time Versioned Rule-Table Temporal Join** (with event buffering until global watermark readiness)
2. **Multi-Input Watermark Alignment, Idle Channels, Allowed Lateness & Late-Event Side Output**
3. **Chandy-Lamport Asynchronous Barrier Alignment & Consistent Checkpointing**
4. **Crash & Exactly-Once Recovery** (checkpoint restore, incomplete-checkpoint discard, and idempotent replay deduplication)
5. **Safe Rule-Version Garbage Collection** (state retention preserving the anchor version at or below `effective_watermark - allowed_lateness`)

---

## Input Workload Specification

`run(workload: dict) -> dict` receives a JSON-serializable dictionary (which **must not be mutated**):

```json
{
  "config": {
    "data_partitions": ["p0", "p1"],
    "rule_channel": "rules",
    "allowed_lateness": 0,
    "enable_rule_gc": true
  },
  "initial_rules": [ ... ],
  "stream": [ ... ]
}
```

### Configuration (`config`, optional object)
- `data_partitions`: non-empty list of unique non-empty strings (default `["p0"]`).
- `rule_channel`: non-empty string disjoint from `data_partitions` (default `"rules"`).
  All configured channels are `all_channels = data_partitions + [rule_channel]`.
- `allowed_lateness`: non-negative strict integer (`int`, not `bool`, default `0`).
- `enable_rule_gc`: boolean (`bool`, default `true`).

### Initial Rules (`initial_rules`, optional list)
List of rule objects seeded before stream step `0`. Duplicate rule identities `(rule_key, effective_event_ts, version_seq)` in `initial_rules` are deduplicated; `initial_rules` do **not** increment `stats.rule_updates_applied`.

### Rule Fields
- `rule_key`: non-empty `str` (matched against `event.key`).
- `effective_event_ts`: strict `int`.
- `version_seq`: strict `int >= 0` (tie-breaker for identical `(rule_key, effective_event_ts)`).
- `tombstone`: `bool` (default `false`). When `true`, deactivates `rule_key` from `effective_event_ts` onward (`action` / `multiplier` / `bonus` / `threshold` are ignored).
- When `tombstone` is `false`:
  - `action`: one of `"allow"`, `"scale"`, `"alert"`, `"drop"` (default `"allow"`).
  - `multiplier`: finite `int | float | str` (not `bool`), parsed via `Decimal(str(multiplier))` (default `1`).
  - `bonus`: strict `int` (default `0`).
  - `threshold`: strict `int | null` (default `null`).
- `tag`: `str | null` (default `null`).

### Stream Step Types (`stream`, required list)
Every channel step (`event`, `rule_update`, `watermark`, `idle`) may carry an optional non-negative strict integer `"offset"` (`offset >= 0` or `null`).

1. **`rule_update`**: `{"type": "rule_update", "channel": "rules", "offset": ..., <rule fields>}`
   - `channel` defaults to `config.rule_channel`; any other channel returns `UNKNOWN_CHANNEL`.
2. **`event`**: `{"type": "event", "channel": "p0", "offset": ..., "event_id": "e1", "key": "k1", "event_ts": 100, "payload": {"amount": 50}}`
   - `channel` must be in `config.data_partitions`; `event_id` and `key` are non-empty `str`; `event_ts` and `payload.amount` are strict `int`.
3. **`watermark`**: `{"type": "watermark", "channel": "p0", "offset": ..., "ts": 100}`
   - `channel` must be in `all_channels`; `ts` is a strict `int`.
4. **`idle`**: `{"type": "idle", "channel": "p1", "offset": ..., "is_idle": true}`
   - `channel` must be in `all_channels`; `is_idle` is a `bool` (default `true`).
5. **`barrier`**: `{"type": "barrier", "channel": "p0", "barrier_id": 1}`
   - `channel` must be in `all_channels`; `barrier_id` is a strict `int >= 1`.
6. **`abort_checkpoint`**: `{"type": "abort_checkpoint", "barrier_id": 1, "reason": "timeout"}`
   - `barrier_id` is a strict `int >= 1`; `reason` is a non-empty `str` (default `"explicit_abort"`).
7. **`crash`**: `{"type": "crash", "reason": "worker_oom"}`
   - `reason` is a non-empty `str` (default `"simulated_crash"`).
8. **`recover`**: `{"type": "recover"}`

---

## Functional Requirements & Semantics

### 1. Event-Time Versioned Rule-Table Temporal Join
- Maintain all retained versions per `rule_key`, ordered by `(effective_event_ts, version_seq)` ascending.
- When evaluating an event `(event_id, key, event_ts, amount)`, select the rule version for `key` maximizing `(effective_event_ts, version_seq)` subject to `effective_event_ts <= event_ts`.
- **Rule Action Evaluation**:
  - **No matching rule** (`rule is None`): emit `"action": "passthrough"`, `"output_amount": amount`, `"flagged": false`, `"rule_effective_ts": null`, `"rule_version_seq": null`, `"rule_tag": null`, `"tombstoned": false`.
  - **Tombstone matched** (`rule.tombstone == true`): emit `"action": "passthrough"`, `"output_amount": amount`, `"flagged": false`, `"rule_effective_ts": null`, `"rule_version_seq": null`, `"rule_tag": null`, `"tombstoned": true`.
  - **`"allow"`**: `output_amount = amount`, `flagged = (threshold is not None and amount >= threshold)`, `action = "allow"`.
  - **`"scale"`**: exact decimal arithmetic `Decimal(amount) * Decimal(str(multiplier)) + Decimal(bonus)` rounded to integer via `ROUND_HALF_UP` (away from zero on exact halves, e.g. `1.5 -> 2`, `-1.5 -> -2`, zero float53 loss on `> 2^53` integers); `flagged = (threshold is not None and output_amount >= threshold)`, `action = "scale"`.
  - **`"alert"`**: `output_amount = amount`, `flagged = True if threshold is None else (amount >= threshold)`, `action = "alert"`.
  - **`"drop"`**: if `threshold is None or amount >= threshold`, drop the event (do not append to `outputs`, increment `stats.dropped_events`, retain `event_id` in deduplication set); otherwise emit with `action = "allow"`, `output_amount = amount`, `flagged = false`, preserving `rule_effective_ts`, `rule_version_seq`, and `rule_tag`.
- **Event Buffering**:
  - Events arriving when `effective_watermark is None` or `event_ts > effective_watermark` **must be buffered** in `event_buffer` so out-of-order rule updates arriving before `effective_watermark` reaches `event_ts` take effect accurately.
  - Whenever `effective_watermark` advances to `W`, drain all buffered events with `event_ts <= W` in strict ascending **`(event_ts, event_id)`** order, evaluate each against the temporal rule table, and append non-dropped records to `outputs` with `"was_allowed_late": false`.
  - Events still in `event_buffer` at end-of-stream remain un-emitted and are reported in `buffered_events` sorted by `(event_ts, event_id)`.

### 2. Multi-Input Watermark Alignment, Idle Channels & Allowed Lateness
- Per-channel watermarks start at `null` (`None`) and advance monotonically (`max(prev, ts)`). Regressive watermarks are ignored.
- Any executed `event`, `rule_update`, or `watermark` on channel `c` sets `idle[c] = false`.
- `idle(c, is_idle)` sets `idle[c] = is_idle` and triggers global watermark recomputation.
- **Global Effective Watermark**:
  - Let `active = [c for c in all_channels if not idle[c]]`.
  - If `active` is empty or any `c in active` has `watermark[c] is None`, `effective_watermark` remains unchanged (never resets to `None` and never decreases).
  - Otherwise `candidate = min(watermark[c] for c in active)` and `effective_watermark = candidate if prev is None else max(prev, candidate)`.
- **Late Events & Allowed Lateness** (let `W = effective_watermark`, `L = allowed_lateness`):
  - If `event_id` has already been seen (emitted, dropped, late-routed, or buffered), skip it and increment `stats.duplicate_events_skipped`.
  - If `W is not None and event_ts < W - L`: route immediately to `late_side_output` with:
    ```json
    {
      "event_id": "...", "channel": "...", "key": "...", "event_ts": 50,
      "watermark_at_arrival": 100, "allowed_lateness": 10, "lateness": 50,
      "reason": "beyond_allowed_lateness", "payload": {"amount": 42}
    }
    ```
  - If `W is not None and W - L <= event_ts <= W`: evaluate immediately against the temporal rule table with `was_allowed_late = (event_ts < W)` (incrementing `stats.allowed_late_events` when `was_allowed_late` is `true`, even if dropped by a `"drop"` rule).
- **Late & Duplicate Rule Updates**:
  - Track all previously seen rule identities `(rule_key, effective_event_ts, version_seq)` in `seen_rule_ids` (persisted in checkpoints and never pruned by GC).
  - If an incoming `rule_update` identity is already in `seen_rule_ids`, skip it and increment `stats.duplicate_rules_skipped`.
  - Otherwise, if `W is not None and effective_event_ts < W - L`, record identity in `seen_rule_ids` and reject the rule into `late_rule_updates` without altering the rule table:
    ```json
    {
      "rule_key": "...", "effective_event_ts": 50, "version_seq": 2,
      "watermark_at_arrival": 200, "allowed_lateness": 10,
      "reason": "beyond_allowed_lateness"
    }
    ```
  - Otherwise insert into the rule table, increment `stats.rule_updates_applied`, and run safe Rule GC if enabled.

### 3. Chandy-Lamport Asynchronous Barrier Alignment & Checkpointing
- Barrier alignment requires **all configured channels** (`all_channels`), regardless of channel idleness.
- Ignore stale barriers (`barrier_id <= last_completed_checkpoint_id`) and duplicate barriers for the active `barrier_id` on an already-aligned channel.
- While `active_barrier_id` is in progress:
  - Any subsequent channel record (`event`, `rule_update`, `watermark`, `idle`, or `barrier` with `barrier_id > active_barrier_id`) arriving on a channel `c in aligned_channels` **must be appended to a FIFO `alignment_buffer`** (preserving global arrival order) without mutating operator state, offsets, watermarks, outputs, or the rule table!
  - If an unaligned channel receives a strictly higher `barrier_id > active_barrier_id`, abort `active_barrier_id` with `reason: "superseded_by_higher_barrier"`, drain `alignment_buffer` in FIFO order, and then dispatch the higher barrier.
  - Explicit `abort_checkpoint(barrier_id, reason)` aborts `active_barrier_id` if it matches, records status `"aborted"`, and drains `alignment_buffer` in FIFO order.
- When the final channel delivers `active_barrier_id`:
  - Atomically snapshot complete operator state **before** draining `alignment_buffer` (`rule_table`, `seen_rule_ids`, `event_buffer`, `seen_event_ids`, `outputs`, `late_side_output`, `late_rule_updates`, `channel_watermarks`, `channel_idle`, `channel_offsets`, `effective_watermark`, `dropped_events`, `allowed_late_events`, `rule_updates_applied`, `pruned_rule_versions`).
  - Append a `"completed"` metadata entry to `checkpoints`:
    ```json
    {
      "checkpoint_id": 1,
      "status": "completed",
      "effective_watermark": 100,
      "channel_watermarks": {"p0": 100, "rules": 100},
      "channel_offsets": {"p0": 2, "rules": 1},
      "buffered_events_count": 0,
      "buffered_event_ids": [],
      "retained_rule_versions": 1,
      "committed_outputs_count": 1,
      "committed_late_count": 0,
      "aligned_buffered_records": 2,
      "sink_tx_id": "tx-cp-1"
    }
    ```
  - Clear `active_barrier_id` and `aligned_channels`, then drain `alignment_buffer` in FIFO arrival order.
- An aborted checkpoint appends:
  ```json
  {
    "checkpoint_id": 2,
    "status": "aborted",
    "reason": "crash_before_alignment",
    "aligned_channels": ["p0"],
    "missing_channels": ["p1", "rules"]
  }
  ```

### 4. Crash & Exactly-Once Recovery
- On `crash`:
  - If a barrier is in flight, abort it (`reason: "crash_before_alignment"`) and discard `alignment_buffer` without draining.
  - Roll volatile operator state back immediately to the latest `"completed"` checkpoint snapshot (or the clean initial snapshot with `initial_rules` if no checkpoint has completed yet), discarding all uncommitted post-checkpoint records/outputs/rules/watermarks.
  - Set `state.crashed = true`.
  - If the stream ends while `crashed == true`, the returned result reflects only the last committed checkpoint state with `state.crashed = true`.
- On `recover`:
  - Must occur only while `crashed == true` (otherwise return `INVALID_RECOVERY_STATE`).
  - Restores the latest `"completed"` checkpoint (or initial snapshot), sets `state.crashed = false`, and appends to `recoveries`:
    ```json
    {
      "recovery_seq": 1,
      "restored_checkpoint_id": 1,
      "restored_channel_offsets": {"p0": 2, "rules": 1},
      "restored_effective_watermark": 100,
      "restored_buffered_events": 0,
      "restored_outputs_count": 1,
      "reason": "worker_oom"
    }
    ```
- On replay after recovery, pre-checkpoint duplicate events (emitted, dropped, or late), duplicate rules (including GC-pruned rules), regressive watermarks, and stale barriers are idempotently skipped, yielding **byte-for-byte identical** `outputs`, `late_side_output`, `late_rule_updates`, and `buffered_events` as a crash-free run.

### 5. Safe Rule-Version Garbage Collection
- When `config.enable_rule_gc` is `true` and `effective_watermark is not None`, compute `cutoff = effective_watermark - allowed_lateness` after each effective watermark advance and after each newly applied `rule_update`.
- For each `rule_key`, let `eligible` be all retained versions with `effective_event_ts <= cutoff`. If `len(eligible) > 1`, prune the oldest `len(eligible) - 1` versions, retaining the single highest `(effective_event_ts, version_seq)` version `<= cutoff` as the anchor (even if it is a tombstone) along with all versions `> cutoff`.
- Increment `state.pruned_rule_versions` by the number of pruned versions (snapshotted in checkpoints). Enabling vs disabling `enable_rule_gc` must never alter `outputs` or `late_side_output`.

---

## Output Contract & Error Codes

### Successful Output Schema
```json
{
  "ok": true,
  "outputs": [
    {
      "event_id": "e1", "channel": "p0", "key": "k1", "event_ts": 100,
      "input_amount": 10, "output_amount": 20, "action": "scale", "flagged": false,
      "rule_effective_ts": 0, "rule_version_seq": 1, "rule_tag": "v1",
      "tombstoned": false, "was_allowed_late": false
    }
  ],
  "late_side_output": [],
  "late_rule_updates": [],
  "buffered_events": [
    {"event_id": "e_future", "channel": "p0", "key": "k1", "event_ts": 250, "input_amount": 10}
  ],
  "checkpoints": [],
  "recoveries": [],
  "watermarks": {
    "effective_watermark": 150,
    "channels": {"p0": 150, "rules": 150},
    "idle_channels": []
  },
  "state": {
    "retained_rule_versions": 1,
    "pruned_rule_versions": 0,
    "rule_keys": ["k1"],
    "crashed": false,
    "in_flight_barrier": null
  },
  "stats": {
    "processed_events": 1,
    "emitted_outputs": 1,
    "dropped_events": 0,
    "late_events": 0,
    "allowed_late_events": 0,
    "duplicate_events_skipped": 0,
    "rule_updates_applied": 1,
    "duplicate_rules_skipped": 0,
    "late_rules_rejected": 0,
    "completed_checkpoints": 0,
    "aborted_checkpoints": 0,
    "recoveries_count": 0
  }
}
```
- When an uncompleted barrier remains at EOF without crash/abort, `state.in_flight_barrier` is:
  `{"barrier_id": int, "aligned_channels": [sorted], "missing_channels": [sorted], "buffered_records": int}`.
- State-derived counters (`processed_events`, `emitted_outputs`, `dropped_events`, `late_events`, `allowed_late_events`, `rule_updates_applied`, `late_rules_rejected`, `pruned_rule_versions`) reflect surviving state (rolled back on crash). Run-lifecycle counters (`duplicate_events_skipped`, `duplicate_rules_skipped`, `completed_checkpoints`, `aborted_checkpoints`, `recoveries_count`) accumulate across the entire run.

### Structured Error Responses
Validation and lifecycle failures return:
```json
{"ok": false, "error": {"code": "<CODE>", "step_index": 0, "message": "..."}}
```
(`step_index` is `null` for root/config/`initial_rules` errors, or the 0-based `stream` index.)

- `INVALID_CONFIG`: invalid root/config/partitions/rule_channel/`allowed_lateness`/`enable_rule_gc`/`initial_rules`/`stream` (including `bool` where `int` is expected).
- `INVALID_STEP`: malformed step dict, unknown step `type`, invalid `event_id`/`key`/`event_ts`/`payload.amount`/`watermark.ts`/`idle.is_idle`/`offset`/`reason`.
- `UNKNOWN_CHANNEL`: data event on non-data partition, `rule_update` on non-`rule_channel`, or unknown channel on `watermark`/`idle`/`barrier`.
- `INVALID_RULE`: invalid rule fields, unsupported action, non-finite/non-numeric `multiplier`, or `bool` passed as integer.
- `INVALID_BARRIER`: `barrier_id` not a strict integer `>= 1`.
- `OPERATOR_CRASHED`: any step other than `"recover"` arrives while `crashed == true`.
- `INVALID_RECOVERY_STATE`: `"recover"` arrives while `crashed == false`.

---

## Scope & Constraints

- Modify `engine.py`; you may add `test.py` and `notes.md`.
- Do **not** modify `test_base.py`, `sample.json`, or `SEED.txt`.
- Pure Python 3.9+ stdlib only; no third-party imports; deterministic output; no input mutation.
