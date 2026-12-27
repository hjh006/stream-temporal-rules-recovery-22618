# Engineering Notes (`stream-temporal-rules-recovery-22618`)

## Architecture Summary

The reference implementation extends `starter/engine.py` into a deterministic, pure-stdlib event-time streaming engine with five coordinated subsystems:

1. **Event-Time Versioned Rule Table (`rule_table` + `bisect_right`)**
   - Each `rule_key` maintains versions sorted ascending by `(effective_event_ts, version_seq)`.
   - Lookups select the rightmost version satisfying `effective_event_ts <= event_ts`, which maximizes `(effective_event_ts, version_seq)` in $O(\log V)$ time without depending on rule arrival order.
   - Tombstone versions deactivate a rule key from `effective_event_ts` onward (`tombstoned=True`, `action="passthrough"`), and later non-tombstone versions reactivate it cleanly.
   - Events with `event_ts > effective_watermark` (or while `effective_watermark is None`) are held in `event_buffer` until watermark alignment guarantees all older rule updates have arrived.

2. **Multi-Input Watermark Alignment & Allowed Lateness**
   - Tracks per-channel monotonic watermarks (`channel_watermarks`) and idleness flags (`channel_idle`).
   - Global `effective_watermark` advances monotonically to `min(channel_watermarks[c] for active channels)` once every non-idle channel has a watermark; if all channels are idle, `effective_watermark` is preserved.
   - Receiving an `event`, `rule_update`, or `watermark` automatically un-idles its channel.
   - Fresh events arriving with `event_ts < effective_watermark - allowed_lateness` route to `late_side_output`; events within `[effective_watermark - allowed_lateness, effective_watermark]` are evaluated immediately against the historical rule table (`was_allowed_late = event_ts < effective_watermark`).
   - Non-duplicate `rule_update` records arriving with `effective_event_ts < effective_watermark - allowed_lateness` are rejected into `late_rule_updates` without mutating the rule table.

3. **Chandy-Lamport Asynchronous Barrier Alignment**
   - Barriers require alignment across all configured channels (`data_partitions + [rule_channel]`), independent of channel idleness.
   - While `active_barrier_id` is in progress, all subsequent records (`event`, `rule_update`, `watermark`, `idle`, and higher `barrier` tokens) arriving on already-aligned channels are appended to a FIFO `alignment_buffer` so zero post-barrier state leaks into the checkpoint snapshot.
   - On completion, the operator atomically captures `_OperatorSnapshot` (rule table, `seen_rule_ids`, `event_buffer`, `seen_event_ids`, outputs, late outputs, watermarks, idle flags, offsets, and state counters), emits deterministic checkpoint metadata (`sink_tx_id = "tx-cp-<id>"`), and drains `alignment_buffer` in arrival order.
   - Higher barriers arriving on an unaligned channel or explicit `abort_checkpoint` abort the older barrier cleanly and drain buffered records.

4. **Crash & Exactly-Once Recovery**
   - `crash` aborts any incomplete barrier (discarding its alignment buffer), rolls volatile state back to the last completed checkpoint (or initial snapshot), and transitions to `crashed=True`.
   - `recover` restores the last completed checkpoint cleanly and records recovery metadata.
   - `seen_event_ids` and `seen_rule_ids` are persisted inside checkpoints (and `seen_rule_ids` is never pruned by Rule GC), so pre-checkpoint duplicate events, duplicate late events, dropped events, stale barriers, and GC-pruned historical rules replayed after recovery are deduplicated idempotently — yielding byte-for-byte identical final `outputs`, `late_side_output`, and `buffered_events` as a crash-free run.

5. **Safe Rule-Version Garbage Collection**
   - When `enable_rule_gc=True` and `effective_watermark is not None`, computes `cutoff = effective_watermark - allowed_lateness`.
   - For each rule key, prunes strictly superseded versions while preserving the single highest `(effective_event_ts, version_seq)` anchor with `effective_event_ts <= cutoff` (including tombstone anchors) plus all versions `> cutoff`, guaranteeing identical temporal-join output whether GC is enabled or disabled.
