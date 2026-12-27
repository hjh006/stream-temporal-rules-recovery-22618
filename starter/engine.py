#!/usr/bin/env python3
from __future__ import annotations

"""Baseline multi-partition event-stream processor skeleton.

Supports basic in-order single-version rule evaluation. Missing features:
  1. Event-time versioned rule-table temporal joins & event buffering
  2. Multi-input watermark alignment with idle channels & allowed lateness
  3. Chandy-Lamport asynchronous barrier alignment & checkpointing
  4. Crash recovery with checkpoint restoration & exactly-once deduplication
  5. Safe rule-version garbage collection
"""

import copy
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
import json
from pathlib import Path
import sys
from typing import Any, Dict, List, Optional, Tuple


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
        output_amount = _round_half_up(Decimal(event.amount) * rule.multiplier + Decimal(rule.bonus))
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


class StreamProcessor:
    """Naive baseline processor (processing-time latest rule, no checkpoints)."""

    def __init__(self, config: EngineConfig, initial_rules: List[RuleVersion]) -> None:
        self.config = config
        self.latest_rules: Dict[str, RuleVersion] = {r.rule_key: r for r in initial_rules}
        self.outputs: List[Dict[str, Any]] = []
        self.dropped_events: int = 0
        self.rule_updates_applied: int = 0
        self.channel_watermarks: Dict[str, Optional[int]] = {ch: None for ch in config.all_channels}
        self.effective_watermark: Optional[int] = None

    def _parse_event_step(self, step: Dict[str, Any], step_index: int) -> StreamEvent:
        ch = step.get("channel")
        if ch not in self.config.data_partitions:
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

        if step_type == "rule_update":
            ch = step.get("channel", self.config.rule_channel)
            if ch != self.config.rule_channel:
                raise StreamEngineError("UNKNOWN_CHANNEL", f"rule_update invalid channel: {ch!r}", step_index)
            rule = parse_rule(step, step_index)
            # Naive processing-time overwrite: ignores effective_event_ts and history.
            self.latest_rules[rule.rule_key] = rule
            self.rule_updates_applied += 1
        elif step_type == "event":
            evt = self._parse_event_step(step, step_index)
            # Naive immediate evaluation: ignores watermarks, buffering, lateness, and dedup.
            rec, dropped = evaluate_event_with_rule(evt, self.latest_rules.get(evt.key), was_allowed_late=False)
            if dropped:
                self.dropped_events += 1
            elif rec is not None:
                self.outputs.append(rec)
        elif step_type == "watermark":
            ch, ts = step.get("channel"), step.get("ts")
            if ch not in self.config.all_channels:
                raise StreamEngineError("UNKNOWN_CHANNEL", f"Unknown channel: {ch!r}", step_index)
            if not _is_strict_int(ts):
                raise StreamEngineError("INVALID_STEP", "watermark.ts must be an integer", step_index)
            self.channel_watermarks[ch] = ts
            if all(v is not None for v in self.channel_watermarks.values()):
                self.effective_watermark = min(v for v in self.channel_watermarks.values() if v is not None)
        elif step_type in {"idle", "barrier", "abort_checkpoint", "crash", "recover"}:
            # TODO: Implement idle watermarks, Chandy-Lamport barriers, checkpoints,
            # crash recovery, and exactly-once replay.
            return

    def build_result(self) -> Dict[str, Any]:
        emitted = len(self.outputs)
        return {
            "ok": True,
            "outputs": list(self.outputs),
            "late_side_output": [],
            "late_rule_updates": [],
            "buffered_events": [],
            "checkpoints": [],
            "recoveries": [],
            "watermarks": {
                "effective_watermark": self.effective_watermark,
                "channels": {ch: self.channel_watermarks[ch] for ch in sorted(self.config.all_channels)},
                "idle_channels": [],
            },
            "state": {
                "retained_rule_versions": len(self.latest_rules),
                "pruned_rule_versions": 0,
                "rule_keys": sorted(self.latest_rules.keys()),
                "crashed": False,
                "in_flight_barrier": None,
            },
            "stats": {
                "processed_events": emitted + self.dropped_events,
                "emitted_outputs": emitted,
                "dropped_events": self.dropped_events,
                "late_events": 0,
                "allowed_late_events": 0,
                "duplicate_events_skipped": 0,
                "rule_updates_applied": self.rule_updates_applied,
                "duplicate_rules_skipped": 0,
                "late_rules_rejected": 0,
                "completed_checkpoints": 0,
                "aborted_checkpoints": 0,
                "recoveries_count": 0,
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
