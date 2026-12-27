#!/usr/bin/env python3
from __future__ import annotations

"""Event-time multi-partition stream processor.

Implements:
  1. Event-time versioned rule-table temporal joins & event buffering
  2. Multi-input watermark alignment with idle channels & allowed lateness
  3. Chandy-Lamport asynchronous barrier alignment & checkpointing
  4. Crash recovery with checkpoint restoration & exactly-once deduplication
  5. Safe rule-version garbage collection
"""

import copy
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP, localcontext
import json
from pathlib import Path
import sys
from typing import Any, Dict, List, Optional, Set, Tuple


VALID_ACTIONS = frozenset({"allow", "scale", "alert", "drop"})
VALID_STEP_TYPES = frozenset(
    {"event", "rule_update", "watermark", "idle", "barrier", "abort_checkpoint", "crash", "recover"}
)


class StreamEngineError(ValueError):
    """Structured engine validation or lifecycle error."""

    def __init__(self, code: str, message: str, step_index: Optional[int] = None) -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.step_index = step_index

    def to_response(self) -> Dict[str, Any]:
        return {"ok": False, "error": {"code": self.code, "step_index": self.step_index, "message": self.message}}


def _is_strict_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _is_nonempty_str(value: Any) -> bool:
    return isinstance(value, str) and len(value.strip()) > 0


def _parse_decimal(value: Any, field_name: str, step_index: Optional[int]) -> Decimal:
    if isinstance(value, bool) or not isinstance(value, (int, float, str)):
        raise StreamEngineError("INVALID_RULE", f"Rule field '{field_name}' must be a finite number", step_index)
    try:
        dec = Decimal(str(value))
    except (InvalidOperation, ValueError) as exc:
        raise StreamEngineError("INVALID_RULE", f"Invalid decimal for '{field_name}': {value!r}", step_index) from exc
    if not dec.is_finite():
        raise StreamEngineError("INVALID_RULE", f"Rule field '{field_name}' must be finite", step_index)
    return dec


def _round_half_up(value: Decimal) -> int:
    return int(value.quantize(Decimal("1"), rounding=ROUND_HALF_UP))


def _scale_amount(amount: int, multiplier: Decimal, bonus: int) -> int:
    """Compute amount * multiplier + bonus with exact decimal ROUND_HALF_UP semantics."""
    if amount == 0:
        return bonus
    sign_d, digits, exp = multiplier.as_tuple()
    assert isinstance(exp, int)
    m_int = 0
    for digit in digits:
        m_int = m_int * 10 + digit
    if sign_d:
        m_int = -m_int
    if m_int == 0:
        return bonus
    if exp >= 0:
        return amount * m_int * (10 ** exp) + bonus
    if -exp <= 2000:
        scale = 10 ** (-exp)
        num = amount * m_int + bonus * scale
        if num == 0:
            return 0
        sign = -1 if num < 0 else 1
        q, r = divmod(abs(num), scale)
        if 2 * r >= scale:
            q += 1
        return sign * q
    prec = max(28, len(str(abs(amount))) + len(digits) + len(str(abs(bonus))) + 10)
    with localcontext() as ctx:
        ctx.prec = prec
        return _round_half_up(Decimal(amount) * multiplier + Decimal(bonus))


def _parse_offset(step: Dict[str, Any], step_index: int) -> Optional[int]:
    if "offset" not in step or step["offset"] is None:
        return None
    offset = step["offset"]
    if not _is_strict_int(offset) or offset < 0:
        raise StreamEngineError("INVALID_STEP", "offset must be a non-negative integer or null", step_index)
    return offset


@dataclass(frozen=True)
class EngineConfig:
    data_partitions: Tuple[str, ...]
    rule_channel: str
    allowed_lateness: int
    enable_rule_gc: bool

    @property
    def all_channels(self) -> Tuple[str, ...]:
        return self.data_partitions + (self.rule_channel,)


@dataclass(frozen=True)
class RuleVersion:
    rule_key: str
    effective_event_ts: int
    version_seq: int
    action: str
    multiplier: Decimal
    bonus: int
    threshold: Optional[int]
    tag: Optional[str]
    tombstone: bool

    @property
    def identity(self) -> Tuple[str, int, int]:
        return (self.rule_key, self.effective_event_ts, self.version_seq)

    @property
    def order_key(self) -> Tuple[int, int]:
        return (self.effective_event_ts, self.version_seq)


@dataclass(frozen=True)
class StreamEvent:
    event_id: str
    channel: str
    key: str
    event_ts: int
    amount: int


def parse_config(raw_cfg: Any) -> EngineConfig:
    raw_cfg = {} if raw_cfg is None else raw_cfg
    if not isinstance(raw_cfg, dict):
        raise StreamEngineError("INVALID_CONFIG", "config must be an object")

    raw_parts = raw_cfg.get("data_partitions", ["p0"])
    if not isinstance(raw_parts, list) or not raw_parts:
        raise StreamEngineError("INVALID_CONFIG", "config.data_partitions must be a non-empty list of unique strings")
    seen_parts: List[str] = []
    for p in raw_parts:
        if not _is_nonempty_str(p) or p in seen_parts:
            raise StreamEngineError("INVALID_CONFIG", f"Invalid or duplicate partition: {p!r}")
        seen_parts.append(p)

    rule_channel = raw_cfg.get("rule_channel", "rules")
    if not _is_nonempty_str(rule_channel) or rule_channel in seen_parts:
        raise StreamEngineError("INVALID_CONFIG", f"Invalid or colliding rule_channel: {rule_channel!r}")

    allowed_lateness = raw_cfg.get("allowed_lateness", 0)
    if not _is_strict_int(allowed_lateness) or allowed_lateness < 0:
        raise StreamEngineError("INVALID_CONFIG", "config.allowed_lateness must be a non-negative integer")

    enable_rule_gc = raw_cfg.get("enable_rule_gc", True)
    if not isinstance(enable_rule_gc, bool):
        raise StreamEngineError("INVALID_CONFIG", "config.enable_rule_gc must be a boolean")

    return EngineConfig(tuple(seen_parts), rule_channel, allowed_lateness, enable_rule_gc)


def parse_rule(raw_rule: Any, step_index: Optional[int] = None) -> RuleVersion:
    if not isinstance(raw_rule, dict):
        raise StreamEngineError("INVALID_RULE", "Rule entry must be an object", step_index)

    rule_key = raw_rule.get("rule_key")
    eff_ts = raw_rule.get("effective_event_ts")
    version_seq = raw_rule.get("version_seq")
    tombstone = raw_rule.get("tombstone", False)
    if not _is_nonempty_str(rule_key):
        raise StreamEngineError("INVALID_RULE", "rule_key must be a non-empty string", step_index)
    if not _is_strict_int(eff_ts):
        raise StreamEngineError("INVALID_RULE", "effective_event_ts must be an integer", step_index)
    if not _is_strict_int(version_seq) or version_seq < 0:
        raise StreamEngineError("INVALID_RULE", "version_seq must be a non-negative integer", step_index)
    if not isinstance(tombstone, bool):
        raise StreamEngineError("INVALID_RULE", "tombstone must be a boolean", step_index)

    if tombstone:
        action, multiplier, bonus, threshold = "tombstone", Decimal("1"), 0, None
    else:
        action = raw_rule.get("action", "allow")
        if not isinstance(action, str) or action not in VALID_ACTIONS:
            raise StreamEngineError("INVALID_RULE", f"Unsupported rule action: {action!r}", step_index)
        multiplier = _parse_decimal(raw_rule.get("multiplier", 1), "multiplier", step_index)
        bonus = raw_rule.get("bonus", 0)
        if not _is_strict_int(bonus):
            raise StreamEngineError("INVALID_RULE", "bonus must be an integer", step_index)
        threshold = raw_rule.get("threshold", None)
        if threshold is not None and not _is_strict_int(threshold):
            raise StreamEngineError("INVALID_RULE", "threshold must be an integer or null", step_index)

    tag = raw_rule.get("tag", None)
    if tag is not None and not isinstance(tag, str):
        raise StreamEngineError("INVALID_RULE", "tag must be a string or null", step_index)

    return RuleVersion(rule_key, eff_ts, version_seq, action, multiplier, bonus, threshold, tag, tombstone)


def evaluate_event_with_rule(
    event: StreamEvent,
    rule: Optional[RuleVersion],
    was_allowed_late: bool = False,
) -> Tuple[Optional[Dict[str, Any]], bool]:
    """Evaluate a single event against a rule version; returns (record, was_dropped)."""
    if rule is None or rule.tombstone:
        return (
            {
                "event_id": event.event_id,
                "channel": event.channel,
                "key": event.key,
                "event_ts": event.event_ts,
                "input_amount": event.amount,
                "output_amount": event.amount,
                "action": "passthrough",
                "flagged": False,
                "rule_effective_ts": None,
                "rule_version_seq": None,
                "rule_tag": None,
                "tombstoned": bool(rule is not None and rule.tombstone),
                "was_allowed_late": was_allowed_late,
            },
            False,
        )

    if rule.action == "drop":
        if rule.threshold is None or event.amount >= rule.threshold:
            return (None, True)
        output_amount, effective_action, flagged = event.amount, "allow", False
    elif rule.action == "scale":
        output_amount = _scale_amount(event.amount, rule.multiplier, rule.bonus)
        effective_action = "scale"
        flagged = rule.threshold is not None and output_amount >= rule.threshold
    elif rule.action == "alert":
        output_amount = event.amount
        effective_action = "alert"
        flagged = True if rule.threshold is None else (output_amount >= rule.threshold)
    else:
        output_amount = event.amount
        effective_action = "allow"
        flagged = rule.threshold is not None and output_amount >= rule.threshold

    return (
        {
            "event_id": event.event_id,
            "channel": event.channel,
            "key": event.key,
            "event_ts": event.event_ts,
            "input_amount": event.amount,
            "output_amount": output_amount,
            "action": effective_action,
            "flagged": flagged,
            "rule_effective_ts": rule.effective_event_ts,
            "rule_version_seq": rule.version_seq,
            "rule_tag": rule.tag,
            "tombstoned": False,
            "was_allowed_late": was_allowed_late,
        },
        False,
    )


@dataclass
class _OperatorSnapshot:
    rule_table: Dict[str, List[RuleVersion]]
    seen_rule_ids: Set[Tuple[str, int, int]]
    event_buffer: List[StreamEvent]
    seen_event_ids: Set[str]
    outputs: List[Dict[str, Any]]
    late_side_output: List[Dict[str, Any]]
    late_rule_updates: List[Dict[str, Any]]
    channel_watermarks: Dict[str, Optional[int]]
    channel_idle: Dict[str, bool]
    channel_offsets: Dict[str, Optional[int]]
    effective_watermark: Optional[int]
    dropped_events: int
    allowed_late_events: int
    rule_updates_applied: int
    pruned_rule_versions: int


class StreamProcessor:
    """Event-time processor with temporal rule joins, watermarks, checkpoints, recovery, and GC."""

    def __init__(self, config: EngineConfig, initial_rules: List[RuleVersion]) -> None:
        self.config = config
        self._data_partition_set = frozenset(config.data_partitions)
        self._all_channel_set = frozenset(config.all_channels)

        # Operator state (snapshotted in checkpoints and rolled back on crash).
        self.rule_table: Dict[str, List[RuleVersion]] = {}
        self.seen_rule_ids: Set[Tuple[str, int, int]] = set()
        self.event_buffer: List[StreamEvent] = []
        self.seen_event_ids: Set[str] = set()
        self.outputs: List[Dict[str, Any]] = []
        self.late_side_output: List[Dict[str, Any]] = []
        self.late_rule_updates: List[Dict[str, Any]] = []
        self.channel_watermarks: Dict[str, Optional[int]] = {ch: None for ch in config.all_channels}
        self.channel_idle: Dict[str, bool] = {ch: False for ch in config.all_channels}
        self.channel_offsets: Dict[str, Optional[int]] = {ch: None for ch in config.all_channels}
        self.effective_watermark: Optional[int] = None
        self.dropped_events: int = 0
        self.allowed_late_events: int = 0
        self.rule_updates_applied: int = 0
        self.pruned_rule_versions: int = 0

        for rule in initial_rules:
            if rule.identity not in self.seen_rule_ids:
                self.seen_rule_ids.add(rule.identity)
                self._insert_rule_sorted(rule)

        # Run-lifecycle state (persists across crash/recovery).
        self.duplicate_events_skipped: int = 0
        self.duplicate_rules_skipped: int = 0
        self.checkpoints: List[Dict[str, Any]] = []
        self.recoveries: List[Dict[str, Any]] = []
        self.last_completed_checkpoint_id: int = 0
        self.latest_snapshot_checkpoint_id: Optional[int] = None
        self.latest_snapshot: _OperatorSnapshot = self._capture_snapshot()
        self.crashed: bool = False
        self.last_crash_reason: Optional[str] = None

        # Chandy-Lamport alignment state.
        self.active_barrier_id: Optional[int] = None
        self.aligned_channels: Set[str] = set()
        self.alignment_buffer: List[Tuple[Any, ...]] = []

    def _insert_rule_sorted(self, rule: RuleVersion) -> None:
        versions = self.rule_table.setdefault(rule.rule_key, [])
        lo, hi = 0, len(versions)
        while lo < hi:
            mid = (lo + hi) // 2
            if versions[mid].order_key < rule.order_key:
                lo = mid + 1
            else:
                hi = mid
        versions.insert(lo, rule)

    def _lookup_rule(self, key: str, event_ts: int) -> Optional[RuleVersion]:
        versions = self.rule_table.get(key)
        if not versions:
            return None
        lo, hi = 0, len(versions)
        while lo < hi:
            mid = (lo + hi) // 2
            if versions[mid].effective_event_ts <= event_ts:
                lo = mid + 1
            else:
                hi = mid
        return versions[lo - 1] if lo > 0 else None

    def _retained_rule_versions(self) -> int:
        return sum(len(versions) for versions in self.rule_table.values())

    def _capture_snapshot(self) -> _OperatorSnapshot:
        return _OperatorSnapshot(
            rule_table={k: list(v) for k, v in self.rule_table.items()},
            seen_rule_ids=set(self.seen_rule_ids),
            event_buffer=list(self.event_buffer),
            seen_event_ids=set(self.seen_event_ids),
            outputs=[dict(rec) for rec in self.outputs],
            late_side_output=[{**rec, "payload": dict(rec["payload"])} for rec in self.late_side_output],
            late_rule_updates=[dict(rec) for rec in self.late_rule_updates],
            channel_watermarks=dict(self.channel_watermarks),
            channel_idle=dict(self.channel_idle),
            channel_offsets=dict(self.channel_offsets),
            effective_watermark=self.effective_watermark,
            dropped_events=self.dropped_events,
            allowed_late_events=self.allowed_late_events,
            rule_updates_applied=self.rule_updates_applied,
            pruned_rule_versions=self.pruned_rule_versions,
        )

    def _restore_snapshot(self, snap: _OperatorSnapshot) -> None:
        self.rule_table = {k: list(v) for k, v in snap.rule_table.items()}
        self.seen_rule_ids = set(snap.seen_rule_ids)
        self.event_buffer = list(snap.event_buffer)
        self.seen_event_ids = set(snap.seen_event_ids)
        self.outputs = [dict(rec) for rec in snap.outputs]
        self.late_side_output = [{**rec, "payload": dict(rec["payload"])} for rec in snap.late_side_output]
        self.late_rule_updates = [dict(rec) for rec in snap.late_rule_updates]
        self.channel_watermarks = dict(snap.channel_watermarks)
        self.channel_idle = dict(snap.channel_idle)
        self.channel_offsets = dict(snap.channel_offsets)
        self.effective_watermark = snap.effective_watermark
        self.dropped_events = snap.dropped_events
        self.allowed_late_events = snap.allowed_late_events
        self.rule_updates_applied = snap.rule_updates_applied
        self.pruned_rule_versions = snap.pruned_rule_versions

    def _update_offset(self, channel: str, offset: Optional[int]) -> None:
        if offset is None:
            return
        prev = self.channel_offsets[channel]
        self.channel_offsets[channel] = offset if prev is None else max(prev, offset)

    def _run_rule_gc(self) -> None:
        if not self.config.enable_rule_gc or self.effective_watermark is None:
            return
        cutoff = self.effective_watermark - self.config.allowed_lateness
        for key, versions in self.rule_table.items():
            # versions is sorted by (effective_event_ts, version_seq) ascending.
            lo, hi = 0, len(versions)
            while lo < hi:
                mid = (lo + hi) // 2
                if versions[mid].effective_event_ts <= cutoff:
                    lo = mid + 1
                else:
                    hi = mid
            # lo is count of eligible versions with effective_event_ts <= cutoff.
            if lo > 1:
                pruned = lo - 1
                self.rule_table[key] = versions[pruned:]
                self.pruned_rule_versions += pruned

    def _drain_event_buffer(self) -> None:
        if self.effective_watermark is None or not self.event_buffer:
            return
        wm = self.effective_watermark
        ready: List[StreamEvent] = []
        remaining: List[StreamEvent] = []
        for evt in self.event_buffer:
            if evt.event_ts <= wm:
                ready.append(evt)
            else:
                remaining.append(evt)
        self.event_buffer = remaining
        ready.sort(key=lambda e: (e.event_ts, e.event_id))
        for evt in ready:
            self._evaluate_and_record(evt, was_allowed_late=False)

    def _recompute_effective_watermark(self) -> None:
        active = [ch for ch in self.config.all_channels if not self.channel_idle[ch]]
        if not active:
            return
        active_wms = [self.channel_watermarks[ch] for ch in active]
        if any(wm is None for wm in active_wms):
            return
        candidate = min(wm for wm in active_wms if wm is not None)
        prev = self.effective_watermark
        if prev is None or candidate > prev:
            self.effective_watermark = candidate
            self._drain_event_buffer()
            self._run_rule_gc()

    def _evaluate_and_record(self, evt: StreamEvent, was_allowed_late: bool) -> None:
        if was_allowed_late:
            self.allowed_late_events += 1
        rec, dropped = evaluate_event_with_rule(
            evt,
            self._lookup_rule(evt.key, evt.event_ts),
            was_allowed_late=was_allowed_late,
        )
        if dropped:
            self.dropped_events += 1
        elif rec is not None:
            self.outputs.append(rec)

    def _execute_rule_update(self, rule: RuleVersion, channel: str, offset: Optional[int]) -> None:
        self._update_offset(channel, offset)
        self.channel_idle[channel] = False
        if rule.identity in self.seen_rule_ids:
            self.duplicate_rules_skipped += 1
            return
        self.seen_rule_ids.add(rule.identity)
        wm = self.effective_watermark
        lateness_limit = self.config.allowed_lateness
        if wm is not None and rule.effective_event_ts < wm - lateness_limit:
            self.late_rule_updates.append(
                {
                    "rule_key": rule.rule_key,
                    "effective_event_ts": rule.effective_event_ts,
                    "version_seq": rule.version_seq,
                    "watermark_at_arrival": wm,
                    "allowed_lateness": lateness_limit,
                    "reason": "beyond_allowed_lateness",
                }
            )
            return
        self._insert_rule_sorted(rule)
        self.rule_updates_applied += 1
        self._run_rule_gc()

    def _execute_event(self, evt: StreamEvent, offset: Optional[int]) -> None:
        self._update_offset(evt.channel, offset)
        self.channel_idle[evt.channel] = False
        if evt.event_id in self.seen_event_ids:
            self.duplicate_events_skipped += 1
            return
        self.seen_event_ids.add(evt.event_id)
        wm = self.effective_watermark
        lateness_limit = self.config.allowed_lateness
        if wm is None or evt.event_ts > wm:
            self.event_buffer.append(evt)
        elif evt.event_ts < wm - lateness_limit:
            self.late_side_output.append(
                {
                    "event_id": evt.event_id,
                    "channel": evt.channel,
                    "key": evt.key,
                    "event_ts": evt.event_ts,
                    "watermark_at_arrival": wm,
                    "allowed_lateness": lateness_limit,
                    "lateness": wm - evt.event_ts,
                    "reason": "beyond_allowed_lateness",
                    "payload": {"amount": evt.amount},
                }
            )
        else:
            self._evaluate_and_record(evt, was_allowed_late=(evt.event_ts < wm))

    def _execute_watermark(self, channel: str, ts: int, offset: Optional[int]) -> None:
        self._update_offset(channel, offset)
        self.channel_idle[channel] = False
        prev = self.channel_watermarks[channel]
        if prev is None or ts > prev:
            self.channel_watermarks[channel] = ts
        self._recompute_effective_watermark()

    def _execute_idle(self, channel: str, is_idle: bool, offset: Optional[int]) -> None:
        self._update_offset(channel, offset)
        self.channel_idle[channel] = is_idle
        self._recompute_effective_watermark()

    def _record_aborted_checkpoint(self, reason: str) -> None:
        assert self.active_barrier_id is not None
        aligned = sorted(self.aligned_channels)
        missing = sorted(ch for ch in self._all_channel_set if ch not in self.aligned_channels)
        self.checkpoints.append(
            {
                "checkpoint_id": self.active_barrier_id,
                "status": "aborted",
                "reason": reason,
                "aligned_channels": aligned,
                "missing_channels": missing,
            }
        )

    def _drain_alignment_buffer(self) -> None:
        pending = self.alignment_buffer
        self.alignment_buffer = []
        for item in pending:
            self._dispatch_item(item)

    def _abort_active_barrier(self, reason: str, drain: bool) -> None:
        self._record_aborted_checkpoint(reason)
        self.active_barrier_id = None
        self.aligned_channels = set()
        if drain:
            self._drain_alignment_buffer()
        else:
            self.alignment_buffer = []

    def _complete_active_barrier(self) -> None:
        assert self.active_barrier_id is not None
        cp_id = self.active_barrier_id
        snap = self._capture_snapshot()
        self.latest_snapshot = snap
        self.latest_snapshot_checkpoint_id = cp_id
        self.last_completed_checkpoint_id = cp_id

        sorted_buf = sorted(self.event_buffer, key=lambda e: (e.event_ts, e.event_id))
        self.checkpoints.append(
            {
                "checkpoint_id": cp_id,
                "status": "completed",
                "effective_watermark": self.effective_watermark,
                "channel_watermarks": {ch: self.channel_watermarks[ch] for ch in sorted(self.config.all_channels)},
                "channel_offsets": {ch: self.channel_offsets[ch] for ch in sorted(self.config.all_channels)},
                "buffered_events_count": len(sorted_buf),
                "buffered_event_ids": [e.event_id for e in sorted_buf],
                "retained_rule_versions": self._retained_rule_versions(),
                "committed_outputs_count": len(self.outputs),
                "committed_late_count": len(self.late_side_output),
                "aligned_buffered_records": len(self.alignment_buffer),
                "sink_tx_id": f"tx-cp-{cp_id}",
            }
        )
        self.active_barrier_id = None
        self.aligned_channels = set()
        self._drain_alignment_buffer()

    def _execute_barrier(self, channel: str, barrier_id: int) -> None:
        if barrier_id <= self.last_completed_checkpoint_id:
            return
        if self.active_barrier_id is None:
            self.active_barrier_id = barrier_id
            self.aligned_channels = {channel}
            if len(self.aligned_channels) == len(self._all_channel_set):
                self._complete_active_barrier()
            return
        if barrier_id < self.active_barrier_id:
            return
        if barrier_id == self.active_barrier_id:
            if channel in self.aligned_channels:
                return
            self.aligned_channels.add(channel)
            if len(self.aligned_channels) == len(self._all_channel_set):
                self._complete_active_barrier()
            return
        # barrier_id > self.active_barrier_id on an unaligned channel: abort, drain FIFO, then dispatch.
        self._abort_active_barrier("superseded_by_higher_barrier", drain=True)
        self._dispatch_item(("barrier", channel, barrier_id))

    def _dispatch_item(self, item: Tuple[Any, ...]) -> None:
        kind = item[0]
        if kind == "barrier":
            _, channel, barrier_id = item
            if self.active_barrier_id is not None and channel in self.aligned_channels:
                if barrier_id > self.active_barrier_id:
                    self.alignment_buffer.append(item)
                return
            self._execute_barrier(channel, barrier_id)
            return

        if kind == "event":
            _, evt, offset = item
            if self.active_barrier_id is not None and evt.channel in self.aligned_channels:
                self.alignment_buffer.append(item)
                return
            self._execute_event(evt, offset)
        elif kind == "rule_update":
            _, rule, channel, offset = item
            if self.active_barrier_id is not None and channel in self.aligned_channels:
                self.alignment_buffer.append(item)
                return
            self._execute_rule_update(rule, channel, offset)
        elif kind == "watermark":
            _, channel, ts, offset = item
            if self.active_barrier_id is not None and channel in self.aligned_channels:
                self.alignment_buffer.append(item)
                return
            self._execute_watermark(channel, ts, offset)
        elif kind == "idle":
            _, channel, is_idle, offset = item
            if self.active_barrier_id is not None and channel in self.aligned_channels:
                self.alignment_buffer.append(item)
                return
            self._execute_idle(channel, is_idle, offset)

    def _parse_event_step(self, step: Dict[str, Any], step_index: int) -> StreamEvent:
        ch = step.get("channel")
        if not isinstance(ch, str) or ch not in self._data_partition_set:
            raise StreamEngineError("UNKNOWN_CHANNEL", f"Unknown data partition: {ch!r}", step_index)
        event_id, key, event_ts, payload = step.get("event_id"), step.get("key"), step.get("event_ts"), step.get("payload")
        if not _is_nonempty_str(event_id) or not _is_nonempty_str(key) or not _is_strict_int(event_ts):
            raise StreamEngineError("INVALID_STEP", "Invalid event_id, key, or event_ts", step_index)
        if not isinstance(payload, dict) or not _is_strict_int(payload.get("amount")):
            raise StreamEngineError("INVALID_STEP", "event.payload.amount must be an integer", step_index)
        return StreamEvent(event_id, ch, key, event_ts, payload["amount"])

    def process_step(self, step: Any, step_index: int) -> None:
        if not isinstance(step, dict):
            raise StreamEngineError("INVALID_STEP", "Stream step must be an object", step_index)
        step_type = step.get("type")
        if not isinstance(step_type, str) or step_type not in VALID_STEP_TYPES:
            raise StreamEngineError("INVALID_STEP", f"Unknown step type: {step_type!r}", step_index)

        if self.crashed and step_type != "recover":
            raise StreamEngineError(
                "OPERATOR_CRASHED",
                f"Step {step_type!r} cannot be processed while operator is crashed",
                step_index,
            )

        if step_type == "recover":
            if not self.crashed:
                raise StreamEngineError("INVALID_RECOVERY_STATE", "recover received while operator is not crashed", step_index)
            self._restore_snapshot(self.latest_snapshot)
            self.crashed = False
            self.recoveries.append(
                {
                    "recovery_seq": len(self.recoveries) + 1,
                    "restored_checkpoint_id": self.latest_snapshot_checkpoint_id,
                    "restored_channel_offsets": {ch: self.channel_offsets[ch] for ch in sorted(self.config.all_channels)},
                    "restored_effective_watermark": self.effective_watermark,
                    "restored_buffered_events": len(self.event_buffer),
                    "restored_outputs_count": len(self.outputs),
                    "reason": self.last_crash_reason,
                }
            )
            return

        if step_type == "crash":
            reason = step.get("reason", "simulated_crash")
            if not _is_nonempty_str(reason):
                raise StreamEngineError("INVALID_STEP", "crash.reason must be a non-empty string", step_index)
            if self.active_barrier_id is not None:
                self._abort_active_barrier("crash_before_alignment", drain=False)
            self._restore_snapshot(self.latest_snapshot)
            self.crashed = True
            self.last_crash_reason = reason
            return

        if step_type == "abort_checkpoint":
            barrier_id = step.get("barrier_id")
            if not _is_strict_int(barrier_id) or barrier_id < 1:
                raise StreamEngineError("INVALID_BARRIER", "barrier_id must be an integer >= 1", step_index)
            reason = step.get("reason", "explicit_abort")
            if not _is_nonempty_str(reason):
                raise StreamEngineError("INVALID_STEP", "abort_checkpoint.reason must be a non-empty string", step_index)
            if self.active_barrier_id == barrier_id:
                self._abort_active_barrier(reason, drain=True)
            return

        if step_type == "barrier":
            ch = step.get("channel")
            if not isinstance(ch, str) or ch not in self._all_channel_set:
                raise StreamEngineError("UNKNOWN_CHANNEL", f"Unknown channel: {ch!r}", step_index)
            barrier_id = step.get("barrier_id")
            if not _is_strict_int(barrier_id) or barrier_id < 1:
                raise StreamEngineError("INVALID_BARRIER", "barrier_id must be an integer >= 1", step_index)
            self._dispatch_item(("barrier", ch, barrier_id))
            return

        offset = _parse_offset(step, step_index)

        if step_type == "rule_update":
            ch = step.get("channel", self.config.rule_channel)
            if not isinstance(ch, str) or ch != self.config.rule_channel:
                raise StreamEngineError("UNKNOWN_CHANNEL", f"rule_update invalid channel: {ch!r}", step_index)
            rule = parse_rule(step, step_index)
            self._dispatch_item(("rule_update", rule, ch, offset))
        elif step_type == "event":
            evt = self._parse_event_step(step, step_index)
            self._dispatch_item(("event", evt, offset))
        elif step_type == "watermark":
            ch, ts = step.get("channel"), step.get("ts")
            if not isinstance(ch, str) or ch not in self._all_channel_set:
                raise StreamEngineError("UNKNOWN_CHANNEL", f"Unknown channel: {ch!r}", step_index)
            if not _is_strict_int(ts):
                raise StreamEngineError("INVALID_STEP", "watermark.ts must be an integer", step_index)
            self._dispatch_item(("watermark", ch, ts, offset))
        elif step_type == "idle":
            ch = step.get("channel")
            if not isinstance(ch, str) or ch not in self._all_channel_set:
                raise StreamEngineError("UNKNOWN_CHANNEL", f"Unknown channel: {ch!r}", step_index)
            is_idle = step.get("is_idle", True)
            if not isinstance(is_idle, bool):
                raise StreamEngineError("INVALID_STEP", "idle.is_idle must be a boolean", step_index)
            self._dispatch_item(("idle", ch, is_idle, offset))

    def build_result(self) -> Dict[str, Any]:
        emitted = len(self.outputs)
        sorted_buffered = sorted(self.event_buffer, key=lambda e: (e.event_ts, e.event_id))
        in_flight: Optional[Dict[str, Any]] = None
        if self.active_barrier_id is not None:
            in_flight = {
                "barrier_id": self.active_barrier_id,
                "aligned_channels": sorted(self.aligned_channels),
                "missing_channels": sorted(ch for ch in self._all_channel_set if ch not in self.aligned_channels),
                "buffered_records": len(self.alignment_buffer),
            }
        return {
            "ok": True,
            "outputs": [dict(rec) for rec in self.outputs],
            "late_side_output": [{**rec, "payload": dict(rec["payload"])} for rec in self.late_side_output],
            "late_rule_updates": [dict(rec) for rec in self.late_rule_updates],
            "buffered_events": [
                {
                    "event_id": evt.event_id,
                    "channel": evt.channel,
                    "key": evt.key,
                    "event_ts": evt.event_ts,
                    "input_amount": evt.amount,
                }
                for evt in sorted_buffered
            ],
            "checkpoints": copy.deepcopy(self.checkpoints),
            "recoveries": copy.deepcopy(self.recoveries),
            "watermarks": {
                "effective_watermark": self.effective_watermark,
                "channels": {ch: self.channel_watermarks[ch] for ch in sorted(self.config.all_channels)},
                "idle_channels": [ch for ch in sorted(self.config.all_channels) if self.channel_idle[ch]],
            },
            "state": {
                "retained_rule_versions": self._retained_rule_versions(),
                "pruned_rule_versions": self.pruned_rule_versions,
                "rule_keys": sorted(self.rule_table.keys()),
                "crashed": self.crashed,
                "in_flight_barrier": in_flight,
            },
            "stats": {
                "processed_events": emitted + self.dropped_events,
                "emitted_outputs": emitted,
                "dropped_events": self.dropped_events,
                "late_events": len(self.late_side_output),
                "allowed_late_events": self.allowed_late_events,
                "duplicate_events_skipped": self.duplicate_events_skipped,
                "rule_updates_applied": self.rule_updates_applied,
                "duplicate_rules_skipped": self.duplicate_rules_skipped,
                "late_rules_rejected": len(self.late_rule_updates),
                "completed_checkpoints": sum(1 for cp in self.checkpoints if cp["status"] == "completed"),
                "aborted_checkpoints": sum(1 for cp in self.checkpoints if cp["status"] == "aborted"),
                "recoveries_count": len(self.recoveries),
            },
        }


def run(workload: Dict[str, Any]) -> Dict[str, Any]:
    """Execute a streaming workload dictionary and return the structured JSON result."""
    try:
        if not isinstance(workload, dict):
            raise StreamEngineError("INVALID_CONFIG", "Workload root must be a JSON object")
        payload = copy.deepcopy(workload)
        config = parse_config(payload.get("config"))
        raw_initial = payload.get("initial_rules", [])
        if not isinstance(raw_initial, list):
            raise StreamEngineError("INVALID_CONFIG", "initial_rules must be a list")
        initial_rules = [parse_rule(r, None) for r in raw_initial]
        raw_stream = payload.get("stream")
        if not isinstance(raw_stream, list):
            raise StreamEngineError("INVALID_CONFIG", "stream must be a list")

        processor = StreamProcessor(config, initial_rules)
        for idx, step in enumerate(raw_stream):
            processor.process_step(step, idx)
        return processor.build_result()
    except StreamEngineError as err:
        return err.to_response()


def main(argv: Optional[List[str]] = None) -> int:
    args = sys.argv[1:] if argv is None else argv
    if len(args) != 1:
        print("Usage: python3 engine.py <workload.json>", file=sys.stderr)
        return 2
    workload = json.loads(Path(args[0]).read_text(encoding="utf-8"))
    print(json.dumps(run(workload), indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
