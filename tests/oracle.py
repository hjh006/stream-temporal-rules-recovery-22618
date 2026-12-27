from __future__ import annotations

"""100% Independent Offline Batch Temporal-Join Ground-Truth Oracle.

IMPORTANT INDEPENDENCE PROPERTIES:
- Zero imports from `starter`, `solution`, or `engine`.
- Zero streaming event-buffering, zero Chandy-Lamport barrier alignment,
  and zero crash/recovery state-machine simulation code.
- Uses exact rational arithmetic (`fractions.Fraction`) completely independent
  of the engine's `decimal.Decimal` arithmetic.
- Evaluates temporal rule joins declaratively in batch over the deduplicated
  event and rule timeline, and audits structural invariants, GC bounds,
  checkpoint/recovery contracts, and crash-free output equivalence.
"""

from dataclasses import dataclass
from fractions import Fraction
import json
from typing import Any, Dict, List, Optional, Set, Tuple


@dataclass(frozen=True)
class OracleRule:
    rule_key: str
    effective_event_ts: int
    version_seq: int
    action: str
    multiplier: Fraction
    bonus: int
    threshold: Optional[int]
    tag: Optional[str]
    tombstone: bool

    @property
    def identity(self) -> Tuple[str, int, int]:
        return (self.rule_key, self.effective_event_ts, self.version_seq)


@dataclass(frozen=True)
class OracleEvent:
    event_id: str
    channel: str
    key: str
    event_ts: int
    amount: int
    arrival_step: int
    wm_at_arrival: Optional[int]


def _fraction_round_half_up(val: Fraction) -> int:
    if val >= 0:
        return int((val + Fraction(1, 2)) // 1)
    return -int(((-val) + Fraction(1, 2)) // 1)


def _parse_oracle_rule(raw: Dict[str, Any]) -> OracleRule:
    tombstone = bool(raw.get("tombstone", False))
    if tombstone:
        return OracleRule(
            rule_key=raw["rule_key"],
            effective_event_ts=raw["effective_event_ts"],
            version_seq=raw["version_seq"],
            action="tombstone",
            multiplier=Fraction(1, 1),
            bonus=0,
            threshold=None,
            tag=raw.get("tag", None),
            tombstone=True,
        )
    return OracleRule(
        rule_key=raw["rule_key"],
        effective_event_ts=raw["effective_event_ts"],
        version_seq=raw["version_seq"],
        action=raw.get("action", "allow"),
        multiplier=Fraction(str(raw.get("multiplier", 1))),
        bonus=int(raw.get("bonus", 0)),
        threshold=raw.get("threshold", None),
        tag=raw.get("tag", None),
        tombstone=False,
    )


def _batch_select_rule(rules_for_key: List[OracleRule], event_ts: int) -> Optional[OracleRule]:
    """Declarative offline temporal join: max (effective_event_ts, version_seq) <= event_ts."""
    eligible = [r for r in rules_for_key if r.effective_event_ts <= event_ts]
    if not eligible:
        return None
    return max(eligible, key=lambda r: (r.effective_event_ts, r.version_seq))


def _batch_eval_event(evt: OracleEvent, rule: Optional[OracleRule], was_allowed_late: bool) -> Tuple[Optional[Dict[str, Any]], bool]:
    if rule is None or rule.tombstone:
        return (
            {
                "event_id": evt.event_id,
                "channel": evt.channel,
                "key": evt.key,
                "event_ts": evt.event_ts,
                "input_amount": evt.amount,
                "output_amount": evt.amount,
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
        if rule.threshold is None or evt.amount >= rule.threshold:
            return (None, True)
        return (
            {
                "event_id": evt.event_id,
                "channel": evt.channel,
                "key": evt.key,
                "event_ts": evt.event_ts,
                "input_amount": evt.amount,
                "output_amount": evt.amount,
                "action": "allow",
                "flagged": False,
                "rule_effective_ts": rule.effective_event_ts,
                "rule_version_seq": rule.version_seq,
                "rule_tag": rule.tag,
                "tombstoned": False,
                "was_allowed_late": was_allowed_late,
            },
            False,
        )

    if rule.action == "scale":
        out_amt = _fraction_round_half_up(Fraction(evt.amount, 1) * rule.multiplier + Fraction(rule.bonus, 1))
        flagged = rule.threshold is not None and out_amt >= rule.threshold
        action = "scale"
    elif rule.action == "alert":
        out_amt = evt.amount
        flagged = True if rule.threshold is None else (out_amt >= rule.threshold)
        action = "alert"
    else:
        out_amt = evt.amount
        flagged = rule.threshold is not None and out_amt >= rule.threshold
        action = "allow"

    return (
        {
            "event_id": evt.event_id,
            "channel": evt.channel,
            "key": evt.key,
            "event_ts": evt.event_ts,
            "input_amount": evt.amount,
            "output_amount": out_amt,
            "action": action,
            "flagged": flagged,
            "rule_effective_ts": rule.effective_event_ts,
            "rule_version_seq": rule.version_seq,
            "rule_tag": rule.tag,
            "tombstoned": False,
            "was_allowed_late": was_allowed_late,
        },
        False,
    )


def evaluate_batch_oracle(logical_workload: Dict[str, Any]) -> Dict[str, Any]:
    """Offline batch ground-truth evaluator over a barrier-free, crash-free logical stream.

    Computes:
      - Watermark timeline (monotonic per-channel + idle channel exclusion)
      - Late data events and late rule updates based on watermark-at-arrival
      - Exact Fraction-based batch temporal join for all ready events
      - Exact GC retained and pruned rule version counts
      - Expected buffered events for event_ts > final_effective_watermark
    """
    cfg = logical_workload.get("config") or {}
    data_partitions = list(cfg.get("data_partitions", ["p0"]))
    rule_channel = cfg.get("rule_channel", "rules")
    allowed_lateness = int(cfg.get("allowed_lateness", 0))
    enable_rule_gc = bool(cfg.get("enable_rule_gc", True))
    all_channels = data_partitions + [rule_channel]

    # Pass 1: Collect flat deduplicated timeline & watermark progression (no streaming buffers)
    ch_wm: Dict[str, Optional[int]] = {c: None for c in all_channels}
    ch_idle: Dict[str, bool] = {c: False for c in all_channels}
    eff_wm: Optional[int] = None
    wm_history: List[Tuple[int, int]] = []  # (step_idx, new_effective_watermark)

    rules_by_key: Dict[str, List[OracleRule]] = {}
    seen_rules: Set[Tuple[str, int, int]] = set()
    late_rules: List[Dict[str, Any]] = []
    rule_updates_applied = 0
    dup_rules = 0

    for raw_r in logical_workload.get("initial_rules", []):
        r = _parse_oracle_rule(raw_r)
        if r.identity not in seen_rules:
            seen_rules.add(r.identity)
            rules_by_key.setdefault(r.rule_key, []).append(r)

    events_non_late: List[OracleEvent] = []
    late_side_output: List[Dict[str, Any]] = []
    seen_events: Set[str] = set()
    dup_events = 0

    def _recompute_wm(step_idx: int) -> None:
        nonlocal eff_wm
        active = [c for c in all_channels if not ch_idle[c]]
        if not active or any(ch_wm[c] is None for c in active):
            return
        cand = min(ch_wm[c] for c in active if ch_wm[c] is not None)
        nxt = cand if eff_wm is None else max(eff_wm, cand)
        if eff_wm is None or nxt > eff_wm:
            eff_wm = nxt
            wm_history.append((step_idx, eff_wm))

    for idx, step in enumerate(logical_workload.get("stream", [])):
        st = step.get("type")
        if st in {"barrier", "abort_checkpoint", "crash", "recover"}:
            continue
        if st == "rule_update":
            ch = step.get("channel", rule_channel)
            ch_idle[ch] = False
            r = _parse_oracle_rule(step)
            if r.identity in seen_rules:
                dup_rules += 1
                continue
            seen_rules.add(r.identity)
            if eff_wm is not None and r.effective_event_ts < eff_wm - allowed_lateness:
                late_rules.append(
                    {
                        "rule_key": r.rule_key,
                        "effective_event_ts": r.effective_event_ts,
                        "version_seq": r.version_seq,
                        "watermark_at_arrival": eff_wm,
                        "allowed_lateness": allowed_lateness,
                        "reason": "beyond_allowed_lateness",
                    }
                )
            else:
                rules_by_key.setdefault(r.rule_key, []).append(r)
                rule_updates_applied += 1
        elif st == "event":
            ch = step["channel"]
            ch_idle[ch] = False
            eid = step["event_id"]
            if eid in seen_events:
                dup_events += 1
                continue
            seen_events.add(eid)
            ets = step["event_ts"]
            amt = step["payload"]["amount"]
            if eff_wm is not None and ets < eff_wm - allowed_lateness:
                late_side_output.append(
                    {
                        "event_id": eid,
                        "channel": ch,
                        "key": step["key"],
                        "event_ts": ets,
                        "watermark_at_arrival": eff_wm,
                        "allowed_lateness": allowed_lateness,
                        "lateness": eff_wm - ets,
                        "reason": "beyond_allowed_lateness",
                        "payload": {"amount": amt},
                    }
                )
            else:
                events_non_late.append(
                    OracleEvent(
                        event_id=eid,
                        channel=ch,
                        key=step["key"],
                        event_ts=ets,
                        amount=amt,
                        arrival_step=idx,
                        wm_at_arrival=eff_wm,
                    )
                )
        elif st == "watermark":
            ch = step["channel"]
            ch_idle[ch] = False
            ts = step["ts"]
            ch_wm[ch] = ts if ch_wm[ch] is None else max(ch_wm[ch], ts)
            _recompute_wm(idx)
        elif st == "idle":
            ch = step["channel"]
            ch_idle[ch] = bool(step.get("is_idle", True))
            _recompute_wm(idx)

    # Pass 2: Declarative batch temporal join & emission-step partitioning
    def _first_wm_step(ts: int) -> Optional[int]:
        for step_i, wval in wm_history:
            if wval >= ts:
                return step_i
        return None

    ready_with_order: List[Tuple[int, int, str, OracleEvent, bool]] = []
    buffered: List[OracleEvent] = []

    for evt in events_non_late:
        if eff_wm is None or evt.event_ts > eff_wm:
            buffered.append(evt)
        else:
            was_allowed_late = evt.wm_at_arrival is not None and evt.event_ts < evt.wm_at_arrival
            wm_step = _first_wm_step(evt.event_ts)
            assert wm_step is not None
            emit_step = max(evt.arrival_step, wm_step)
            ready_with_order.append((emit_step, evt.event_ts, evt.event_id, evt, was_allowed_late))

    ready_with_order.sort(key=lambda t: (t[0], t[1], t[2]))

    outputs: List[Dict[str, Any]] = []
    dropped_events = 0
    allowed_late_events = 0

    for _, _, _, evt, was_allowed_late in ready_with_order:
        if was_allowed_late:
            allowed_late_events += 1
        rule = _batch_select_rule(rules_by_key.get(evt.key, []), evt.event_ts)
        rec, dropped = _batch_eval_event(evt, rule, was_allowed_late=was_allowed_late)
        if dropped:
            dropped_events += 1
        elif rec is not None:
            outputs.append(rec)

    buffered_out = [
        {
            "event_id": e.event_id,
            "channel": e.channel,
            "key": e.key,
            "event_ts": e.event_ts,
            "input_amount": e.amount,
        }
        for e in sorted(buffered, key=lambda x: (x.event_ts, x.event_id))
    ]

    # Pass 3: Declarative batch safe Rule GC calculation
    total_rule_versions = sum(len(vs) for vs in rules_by_key.values())
    pruned_rule_versions = 0
    if enable_rule_gc and eff_wm is not None:
        cutoff = eff_wm - allowed_lateness
        for vs in rules_by_key.values():
            eligible_le = [r for r in vs if r.effective_event_ts <= cutoff]
            if len(eligible_le) > 1:
                pruned_rule_versions += len(eligible_le) - 1
    retained_rule_versions = total_rule_versions - pruned_rule_versions

    return {
        "ok": True,
        "outputs": outputs,
        "late_side_output": late_side_output,
        "late_rule_updates": late_rules,
        "buffered_events": buffered_out,
        "watermarks": {
            "effective_watermark": eff_wm,
            "channels": {c: ch_wm[c] for c in sorted(all_channels)},
            "idle_channels": sorted(c for c, flag in ch_idle.items() if flag),
        },
        "state": {
            "retained_rule_versions": retained_rule_versions,
            "pruned_rule_versions": pruned_rule_versions,
            "rule_keys": sorted(rules_by_key.keys()),
        },
        "stats": {
            "processed_events": len(outputs) + dropped_events + len(late_side_output),
            "emitted_outputs": len(outputs),
            "dropped_events": dropped_events,
            "late_events": len(late_side_output),
            "allowed_late_events": allowed_late_events,
            "duplicate_events_skipped": dup_events,
            "rule_updates_applied": rule_updates_applied,
            "duplicate_rules_skipped": dup_rules,
            "late_rules_rejected": len(late_rules),
        },
    }


def _check_schema_and_invariants(actual: Dict[str, Any], allowed_lateness: int) -> List[str]:
    errs: List[str] = []
    if not isinstance(actual, dict):
        return ["Result is not a dict"]
    if actual.get("ok") is not True:
        return [f"Expected ok=True, got {actual!r}"]

    required_top = {
        "ok",
        "outputs",
        "late_side_output",
        "late_rule_updates",
        "buffered_events",
        "checkpoints",
        "recoveries",
        "watermarks",
        "state",
        "stats",
    }
    missing = sorted(required_top - set(actual.keys()))
    if missing:
        return [f"Missing top-level keys: {missing}"]

    # Uniqueness of event_ids across outputs, late_side_output, buffered_events
    out_ids = [r.get("event_id") for r in actual["outputs"]]
    late_ids = [r.get("event_id") for r in actual["late_side_output"]]
    buf_ids = [r.get("event_id") for r in actual["buffered_events"]]
    all_ids = out_ids + late_ids + buf_ids
    if len(all_ids) != len(set(all_ids)):
        errs.append("Duplicate event_id detected across outputs / late_side_output / buffered_events")

    # Late side output mathematical invariant
    for rec in actual["late_side_output"]:
        wm_arr = rec.get("watermark_at_arrival")
        ets = rec.get("event_ts")
        lat = rec.get("lateness")
        al = rec.get("allowed_lateness")
        if al != allowed_lateness:
            errs.append(f"Late record {rec.get('event_id')} allowed_lateness={al} != {allowed_lateness}")
        if not isinstance(wm_arr, int) or not isinstance(ets, int):
            errs.append(f"Late record {rec.get('event_id')} missing integer timestamps")
        elif not (ets < wm_arr - allowed_lateness and lat == wm_arr - ets):
            errs.append(
                f"Late record {rec.get('event_id')} violates ets < wm - L: ets={ets}, wm={wm_arr}, L={allowed_lateness}, lat={lat}"
            )

    # Stats internal consistency
    st = actual["stats"]
    if st.get("emitted_outputs") != len(actual["outputs"]):
        errs.append(f"stats.emitted_outputs={st.get('emitted_outputs')} != len(outputs)={len(actual['outputs'])}")
    if st.get("late_events") != len(actual["late_side_output"]):
        errs.append(f"stats.late_events={st.get('late_events')} != len(late_side_output)={len(actual['late_side_output'])}")
    if st.get("processed_events") != st.get("emitted_outputs", 0) + st.get("dropped_events", 0) + st.get("late_events", 0):
        errs.append("stats.processed_events != emitted_outputs + dropped_events + late_events")
    if st.get("late_rules_rejected") != len(actual["late_rule_updates"]):
        errs.append("stats.late_rules_rejected != len(late_rule_updates)")

    comp_cp = sum(1 for c in actual["checkpoints"] if c.get("status") == "completed")
    abort_cp = sum(1 for c in actual["checkpoints"] if c.get("status") == "aborted")
    if st.get("completed_checkpoints") != comp_cp:
        errs.append(f"stats.completed_checkpoints={st.get('completed_checkpoints')} != {comp_cp}")
    if st.get("aborted_checkpoints") != abort_cp:
        errs.append(f"stats.aborted_checkpoints={st.get('aborted_checkpoints')} != {abort_cp}")
    if st.get("recoveries_count") != len(actual["recoveries"]):
        errs.append(f"stats.recoveries_count={st.get('recoveries_count')} != {len(actual['recoveries'])}")

    # Checkpoint watermark monotonicity
    prev_cp_wm: Optional[int] = None
    prev_cp_id = 0
    for cp in actual["checkpoints"]:
        if cp.get("status") == "completed":
            cid = cp.get("checkpoint_id", 0)
            if cid <= prev_cp_id:
                errs.append(f"Completed checkpoint IDs not strictly increasing: {cid} <= {prev_cp_id}")
            prev_cp_id = cid
            cwm = cp.get("effective_watermark")
            if cwm is not None and prev_cp_wm is not None and cwm < prev_cp_wm:
                errs.append(f"Completed checkpoint effective_watermark regressed: {cwm} < {prev_cp_wm}")
            if cwm is not None:
                prev_cp_wm = cwm

    return errs


def verify_case_result(
    actual: Dict[str, Any],
    workload: Dict[str, Any],
    logical_workload: Optional[Dict[str, Any]] = None,
    expected_error: Optional[Dict[str, Any]] = None,
    contract_checks: Optional[Dict[str, Any]] = None,
    crash_free_actual: Optional[Dict[str, Any]] = None,
) -> Tuple[bool, Optional[str]]:
    """Verify candidate output against the independent offline batch oracle and contracts."""
    if expected_error is not None:
        if not isinstance(actual, dict) or actual.get("ok") is not False:
            return False, f"Expected error {expected_error['code']}, got ok={actual.get('ok') if isinstance(actual, dict) else type(actual)}"
        err_obj = actual.get("error") or {}
        if err_obj.get("code") != expected_error["code"]:
            return False, f"Expected error code {expected_error['code']!r}, got {err_obj.get('code')!r}"
        if "step_index" in expected_error and err_obj.get("step_index") != expected_error["step_index"]:
            return False, f"Expected step_index={expected_error['step_index']!r}, got {err_obj.get('step_index')!r}"
        return True, None

    ref_workload = logical_workload if logical_workload is not None else workload
    allowed_lateness = int((ref_workload.get("config") or {}).get("allowed_lateness", 0))

    inv_errors = _check_schema_and_invariants(actual, allowed_lateness)
    if inv_errors:
        return False, inv_errors[0]

    oracle_res = evaluate_batch_oracle(ref_workload)

    # 1. Exact offline batch temporal-join outputs, late side output, late rules, and buffered events
    for field in ("outputs", "late_side_output", "late_rule_updates", "buffered_events"):
        if actual[field] != oracle_res[field]:
            return False, (
                f"Mismatch in '{field}': "
                f"actual={json.dumps(actual[field], sort_keys=True)[:260]} "
                f"expected={json.dumps(oracle_res[field], sort_keys=True)[:260]}"
            )

    # 2. Watermarks & GC state check (unless overridden for special post-crash-no-recover cases)
    checks = contract_checks or {}
    if not checks.get("skip_watermark_check", False):
        if actual["watermarks"] != oracle_res["watermarks"]:
            return False, f"Mismatch in 'watermarks': actual={actual['watermarks']} expected={oracle_res['watermarks']}"

    for st_key in ("retained_rule_versions", "pruned_rule_versions", "rule_keys"):
        if actual["state"].get(st_key) != oracle_res["state"][st_key]:
            return False, f"Mismatch in state.{st_key}: actual={actual['state'].get(st_key)} expected={oracle_res['state'][st_key]}"

    exp_crashed = checks.get("expected_crashed", False)
    if actual["state"].get("crashed") != exp_crashed:
        return False, f"Mismatch in state.crashed: actual={actual['state'].get('crashed')} expected={exp_crashed}"

    if "expected_in_flight_barrier" in checks:
        if actual["state"].get("in_flight_barrier") != checks["expected_in_flight_barrier"]:
            return False, (
                f"Mismatch in state.in_flight_barrier: "
                f"actual={actual['state'].get('in_flight_barrier')} expected={checks['expected_in_flight_barrier']}"
            )
    elif actual["state"].get("in_flight_barrier") is not None:
        return False, f"Unexpected non-null state.in_flight_barrier: {actual['state'].get('in_flight_barrier')}"

    # 3. Core state-derived stats match oracle
    for k in (
        "processed_events",
        "emitted_outputs",
        "dropped_events",
        "late_events",
        "allowed_late_events",
        "rule_updates_applied",
        "late_rules_rejected",
    ):
        if actual["stats"].get(k) != oracle_res["stats"][k]:
            return False, f"Mismatch in stats.{k}: actual={actual['stats'].get(k)} expected={oracle_res['stats'][k]}"

    # 4. Run-lifecycle stats (duplicates, checkpoints, recoveries)
    expected_dup_events = checks.get("duplicate_events_skipped", oracle_res["stats"]["duplicate_events_skipped"])
    if actual["stats"].get("duplicate_events_skipped") != expected_dup_events:
        return False, f"Mismatch in stats.duplicate_events_skipped: actual={actual['stats'].get('duplicate_events_skipped')} expected={expected_dup_events}"

    expected_dup_rules = checks.get("duplicate_rules_skipped", oracle_res["stats"]["duplicate_rules_skipped"])
    if actual["stats"].get("duplicate_rules_skipped") != expected_dup_rules:
        return False, f"Mismatch in stats.duplicate_rules_skipped: actual={actual['stats'].get('duplicate_rules_skipped')} expected={expected_dup_rules}"

    # 5. Checkpoint & recovery contract checks
    if "expected_checkpoints" in checks:
        if actual["checkpoints"] != checks["expected_checkpoints"]:
            return False, (
                f"Mismatch in checkpoints: "
                f"actual={json.dumps(actual['checkpoints'], sort_keys=True)[:300]} "
                f"expected={json.dumps(checks['expected_checkpoints'], sort_keys=True)[:300]}"
            )
    elif actual["checkpoints"]:
        return False, f"Expected no checkpoints, got {actual['checkpoints']}"

    if "expected_recoveries" in checks:
        if actual["recoveries"] != checks["expected_recoveries"]:
            return False, (
                f"Mismatch in recoveries: "
                f"actual={json.dumps(actual['recoveries'], sort_keys=True)[:260]} "
                f"expected={json.dumps(checks['expected_recoveries'], sort_keys=True)[:260]}"
            )
    elif actual["recoveries"]:
        return False, f"Expected no recoveries, got {actual['recoveries']}"

    # 6. Crash-free byte-for-byte output equivalence check
    if crash_free_actual is not None:
        if not crash_free_actual.get("ok"):
            return False, f"Crash-free reference run failed: {crash_free_actual}"
        for field in ("outputs", "late_side_output", "late_rule_updates", "buffered_events"):
            if json.dumps(actual[field], sort_keys=True) != json.dumps(crash_free_actual[field], sort_keys=True):
                return False, f"Crash-recovery run diverged from crash-free run on '{field}'"

    return True, None
