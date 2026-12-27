from __future__ import annotations

"""42 deterministic hidden evaluation cases for stream-temporal-rules-recovery-22618.

Breakdown:
  - 16 core cases  (36.0 pts)
  - 20 edge cases  (14.0 pts)
  -  6 legacy cases (10.0 pts)
"""

import copy
from dataclasses import dataclass
from typing import Any, Dict, List, Optional


@dataclass(frozen=True)
class CaseSpec:
    case_id: str
    group: str
    feature_area: str
    title: str
    workload: Dict[str, Any]
    logical_workload: Optional[Dict[str, Any]] = None
    crash_free_workload: Optional[Dict[str, Any]] = None
    expected_error: Optional[Dict[str, Any]] = None
    contract_checks: Optional[Dict[str, Any]] = None


def _evt(
    channel: str,
    event_id: str,
    key: str,
    event_ts: int,
    amount: int,
    offset: Optional[int] = None,
) -> Dict[str, Any]:
    d: Dict[str, Any] = {
        "type": "event",
        "channel": channel,
        "event_id": event_id,
        "key": key,
        "event_ts": event_ts,
        "payload": {"amount": amount},
    }
    if offset is not None:
        d["offset"] = offset
    return d


def _rule(
    rule_key: str,
    effective_event_ts: int,
    version_seq: int,
    action: str = "allow",
    multiplier: Any = 1,
    bonus: int = 0,
    threshold: Optional[int] = None,
    tag: Optional[str] = None,
    tombstone: bool = False,
    channel: str = "rules",
    offset: Optional[int] = None,
) -> Dict[str, Any]:
    d: Dict[str, Any] = {
        "type": "rule_update",
        "channel": channel,
        "rule_key": rule_key,
        "effective_event_ts": effective_event_ts,
        "version_seq": version_seq,
        "tombstone": tombstone,
    }
    if not tombstone:
        d["action"] = action
        d["multiplier"] = multiplier
        d["bonus"] = bonus
        d["threshold"] = threshold
    if tag is not None:
        d["tag"] = tag
    if offset is not None:
        d["offset"] = offset
    return d


def _wm(channel: str, ts: int, offset: Optional[int] = None) -> Dict[str, Any]:
    d: Dict[str, Any] = {"type": "watermark", "channel": channel, "ts": ts}
    if offset is not None:
        d["offset"] = offset
    return d


def _idle(channel: str, is_idle: bool = True, offset: Optional[int] = None) -> Dict[str, Any]:
    d: Dict[str, Any] = {"type": "idle", "channel": channel, "is_idle": is_idle}
    if offset is not None:
        d["offset"] = offset
    return d


def _barrier(channel: str, barrier_id: int) -> Dict[str, Any]:
    return {"type": "barrier", "channel": channel, "barrier_id": barrier_id}


def build_cases() -> List[CaseSpec]:
    cases: List[CaseSpec] = []

    # =========================================================================
    # GROUP 1: CORE CASES (16 cases x 2.25 pts = 36.0 pts)
    # =========================================================================

    # core_01
    cases.append(
        CaseSpec(
            case_id="core_01_temporal_join_multi_version_ordering",
            group="core",
            feature_area="temporal_join",
            title="Events join historical rule version <= event_ts, not latest ingested rule",
            workload={
                "config": {"data_partitions": ["p0"], "rule_channel": "rules", "enable_rule_gc": False},
                "stream": [
                    _rule("tier_a", 0, 1, "scale", "2", tag="v1"),
                    _rule("tier_a", 100, 2, "scale", "3", tag="v2"),
                    _rule("tier_a", 200, 3, "scale", "5", bonus=7, threshold=50, tag="v3"),
                    _evt("p0", "e_era1", "tier_a", 40, 10),
                    _evt("p0", "e_era2_exact", "tier_a", 100, 10),
                    _evt("p0", "e_era2_mid", "tier_a", 199, 10),
                    _evt("p0", "e_era3", "tier_a", 250, 10),
                    _wm("p0", 300),
                    _wm("rules", 300),
                ],
            },
        )
    )

    # core_02
    cases.append(
        CaseSpec(
            case_id="core_02_out_of_order_rule_arrives_after_event",
            group="core",
            feature_area="temporal_join",
            title="Events arriving ahead of rule watermark wait for out-of-order rule update",
            workload={
                "config": {"data_partitions": ["p0"], "rule_channel": "rules"},
                "initial_rules": [
                    {"rule_key": "fx", "effective_event_ts": 0, "version_seq": 1, "action": "scale", "multiplier": "1", "tag": "v0"}
                ],
                "stream": [
                    _evt("p0", "e_early", "fx", 40, 100),
                    _evt("p0", "e_wait_1", "fx", 120, 100),
                    _evt("p0", "e_wait_2", "fx", 180, 100),
                    _wm("p0", 200),
                    _wm("rules", 50),
                    # Now e_early (ts=40) emitted with v0; e_wait_1 & e_wait_2 still buffered!
                    _rule("fx", 100, 2, "scale", "1.5", tag="v2"),
                    _rule("fx", 150, 3, "scale", "2.5", tag="v3"),
                    _wm("rules", 200),
                ],
            },
        )
    )

    # core_03
    cases.append(
        CaseSpec(
            case_id="core_03_out_of_order_rule_versions_reverse_ingestion",
            group="core",
            feature_area="temporal_join",
            title="Rule updates ingested in reverse event-time order resolve accurately",
            workload={
                "config": {"data_partitions": ["p0"], "rule_channel": "rules"},
                "stream": [
                    _rule("sku", 300, 3, "scale", "4", tag="v300"),
                    _rule("sku", 100, 1, "scale", "2", tag="v100"),
                    _rule("sku", 200, 2, "scale", "3", tag="v200"),
                    _evt("p0", "e3", "sku", 350, 10),
                    _evt("p0", "e1", "sku", 150, 10),
                    _evt("p0", "e2", "sku", 250, 10),
                    _wm("p0", 400),
                    _wm("rules", 400),
                ],
            },
        )
    )

    # core_04
    cases.append(
        CaseSpec(
            case_id="core_04_same_ts_rule_version_seq_tiebreak",
            group="core",
            feature_area="temporal_join",
            title="Highest version_seq wins at identical effective_event_ts regardless of arrival order",
            workload={
                "config": {"data_partitions": ["p0"], "rule_channel": "rules"},
                "stream": [
                    _rule("k1", 100, 1, "scale", "2", tag="seq1"),
                    _rule("k1", 100, 5, "scale", "9", tag="seq5"),
                    _rule("k1", 100, 3, "scale", "4", tag="seq3"),
                    _evt("p0", "e_before", "k1", 99, 10),
                    _evt("p0", "e_at", "k1", 100, 10),
                    _evt("p0", "e_after", "k1", 120, 10),
                    _wm("p0", 150),
                    _wm("rules", 150),
                ],
            },
        )
    )

    # core_05
    cases.append(
        CaseSpec(
            case_id="core_05_rule_tombstone_and_reactivation",
            group="core",
            feature_area="temporal_join",
            title="Rule tombstone deactivates key and later version reactivates it",
            workload={
                "config": {"data_partitions": ["p0"], "rule_channel": "rules"},
                "stream": [
                    _rule("acct", 10, 1, "scale", "3", tag="active1"),
                    _rule("acct", 100, 2, tombstone=True),
                    _rule("acct", 200, 3, "alert", threshold=50, tag="reactivated"),
                    _evt("p0", "e0", "acct", 5, 60),
                    _evt("p0", "e1", "acct", 50, 60),
                    _evt("p0", "e2", "acct", 100, 60),
                    _evt("p0", "e3", "acct", 150, 60),
                    _evt("p0", "e4", "acct", 250, 60),
                    _wm("p0", 300),
                    _wm("rules", 300),
                ],
            },
        )
    )

    # core_06
    cases.append(
        CaseSpec(
            case_id="core_06_multi_partition_watermark_alignment",
            group="core",
            feature_area="watermark_alignment",
            title="Global watermark equals min across all active data partitions and rule channel",
            workload={
                "config": {"data_partitions": ["p0", "p1"], "rule_channel": "rules"},
                "initial_rules": [
                    {"rule_key": "k", "effective_event_ts": 0, "version_seq": 1, "action": "scale", "multiplier": "2", "tag": "v1"}
                ],
                "stream": [
                    _evt("p0", "e_p0_100", "k", 100, 5),
                    _evt("p1", "e_p1_040", "k", 40, 5),
                    _evt("p1", "e_p1_100", "k", 100, 7),
                    _wm("p0", 200),
                    _wm("rules", 200),
                    _wm("p1", 50),
                    # Only e_p1_040 ready at W=50; p0_100 and p1_100 stay buffered until p1 advances!
                    _rule("k", 80, 2, "scale", "4", tag="v2"),
                    _wm("p1", 150),
                ],
            },
        )
    )

    # core_07
    cases.append(
        CaseSpec(
            case_id="core_07_idle_channel_unblocks_global_watermark",
            group="core",
            feature_area="watermark_alignment",
            title="Marking stalled partition idle advances global watermark; wakeup event < W is late and re-activates channel",
            workload={
                "config": {"data_partitions": ["p0", "p1"], "rule_channel": "rules"},
                "initial_rules": [
                    {"rule_key": "k", "effective_event_ts": 0, "version_seq": 1, "action": "allow", "tag": "base"}
                ],
                "stream": [
                    _evt("p0", "e1", "k", 100, 10),
                    _wm("p0", 150),
                    _wm("rules", 150),
                    _wm("p1", 20),
                    _idle("p1", True),
                    # W jumps to 150 while p1 is idle and drains e1!
                    _evt("p1", "e_late_wake", "k", 120, 15),
                    # p1 is now active again at wm=20, so e2 (ts=180) must wait buffered even as p0/rules advance to 200!
                    _evt("p0", "e2", "k", 180, 20),
                    _wm("p0", 200),
                    _wm("rules", 200),
                ],
            },
        )
    )

    # core_08
    cases.append(
        CaseSpec(
            case_id="core_08_late_event_side_output_zero_lateness",
            group="core",
            feature_area="late_side_output",
            title="With allowed_lateness=0, events < W route to late_side_output while event_ts == W succeeds",
            workload={
                "config": {"data_partitions": ["p0"], "rule_channel": "rules", "allowed_lateness": 0},
                "initial_rules": [
                    {"rule_key": "k", "effective_event_ts": 0, "version_seq": 1, "action": "scale", "multiplier": "2", "tag": "v1"}
                ],
                "stream": [
                    _evt("p0", "e_on1", "k", 50, 10),
                    _wm("p0", 100),
                    _wm("rules", 100),
                    _evt("p0", "e_late1", "k", 99, 15),
                    _evt("p0", "e_boundary", "k", 100, 20),
                    _evt("p0", "e_late2", "k", 10, 25),
                    _evt("p0", "e_future", "k", 120, 30),
                    _wm("p0", 130),
                    _wm("rules", 130),
                ],
            },
        )
    )

    # core_09
    cases.append(
        CaseSpec(
            case_id="core_09_allowed_lateness_window_and_cutoff",
            group="core",
            feature_area="late_side_output",
            title="Allowed-late events in [W - L, W) join historical rules; events < W - L go to side output",
            workload={
                "config": {"data_partitions": ["p0"], "rule_channel": "rules", "allowed_lateness": 25},
                "initial_rules": [
                    {"rule_key": "k", "effective_event_ts": 0, "version_seq": 1, "action": "scale", "multiplier": "2", "tag": "v1"},
                    {"rule_key": "k", "effective_event_ts": 85, "version_seq": 2, "action": "scale", "multiplier": "10", "tag": "v2"},
                ],
                "stream": [
                    _wm("p0", 100),
                    _wm("rules", 100),
                    _evt("p0", "e_too_late", "k", 74, 5),
                    _evt("p0", "e_exact_cutoff", "k", 75, 5),
                    _evt("p0", "e_allowed_v2", "k", 90, 5),
                    _evt("p0", "e_ontime_eq", "k", 100, 5),
                ],
            },
        )
    )

    # core_10
    cases.append(
        CaseSpec(
            case_id="core_10_chandy_lamport_barrier_alignment_data_isolation",
            group="core",
            feature_area="barrier_checkpoint",
            title="Chandy-Lamport barrier buffers post-barrier data & watermarks on aligned partition",
            workload={
                "config": {"data_partitions": ["p0", "p1"], "rule_channel": "rules"},
                "initial_rules": [
                    {"rule_key": "k", "effective_event_ts": 0, "version_seq": 1, "action": "scale", "multiplier": "2", "tag": "v1"}
                ],
                "stream": [
                    _evt("p0", "e_pre", "k", 40, 10, offset=1),
                    _wm("p0", 50, offset=2),
                    _barrier("p0", 1),
                    # Post-barrier on already-aligned p0: must NOT leak into checkpoint 1!
                    _evt("p0", "e_post", "k", 90, 20, offset=3),
                    _wm("p0", 120, offset=4),
                    # Pre-barrier on p1 and rules:
                    _wm("p1", 50, offset=1),
                    _wm("rules", 50, offset=1),
                    _barrier("p1", 1),
                    _barrier("rules", 1),
                    # Final watermarks so e_post drains cleanly
                    _wm("p1", 120, offset=2),
                    _wm("rules", 120, offset=2),
                ],
            },
            contract_checks={
                "expected_checkpoints": [
                    {
                        "checkpoint_id": 1,
                        "status": "completed",
                        "effective_watermark": 50,
                        "channel_watermarks": {"p0": 50, "p1": 50, "rules": 50},
                        "channel_offsets": {"p0": 2, "p1": 1, "rules": 1},
                        "buffered_events_count": 0,
                        "buffered_event_ids": [],
                        "retained_rule_versions": 1,
                        "committed_outputs_count": 1,
                        "committed_late_count": 0,
                        "aligned_buffered_records": 2,
                        "sink_tx_id": "tx-cp-1",
                    }
                ]
            },
        )
    )

    # core_11 (primary mutation target!)
    cases.append(
        CaseSpec(
            case_id="core_11_chandy_lamport_barrier_alignment_rule_isolation",
            group="core",
            feature_area="barrier_checkpoint",
            title="Chandy-Lamport barrier prevents post-barrier rule_update from leaking into checkpoint snapshot",
            workload={
                "config": {"data_partitions": ["p0"], "rule_channel": "rules"},
                "initial_rules": [
                    {"rule_key": "k", "effective_event_ts": 0, "version_seq": 1, "action": "scale", "multiplier": "2", "tag": "v1"}
                ],
                "stream": [
                    _wm("rules", 50, offset=1),
                    _barrier("rules", 1),
                    # Post-barrier rule update & watermark on aligned rule_channel:
                    _rule("k", 80, 2, "scale", "10", tag="v2", offset=2),
                    _wm("rules", 150, offset=3),
                    # Pre-barrier event & watermark on p0:
                    _evt("p0", "e_pre", "k", 90, 7, offset=1),
                    _wm("p0", 150, offset=2),
                    _barrier("p0", 1),
                ],
            },
            contract_checks={
                "expected_checkpoints": [
                    {
                        "checkpoint_id": 1,
                        "status": "completed",
                        "effective_watermark": 50,
                        "channel_watermarks": {"p0": 150, "rules": 50},
                        "channel_offsets": {"p0": 2, "rules": 1},
                        "buffered_events_count": 1,
                        "buffered_event_ids": ["e_pre"],
                        "retained_rule_versions": 1,
                        "committed_outputs_count": 0,
                        "committed_late_count": 0,
                        "aligned_buffered_records": 2,
                        "sink_tx_id": "tx-cp-1",
                    }
                ]
            },
        )
    )

    # core_12
    c12_clean = {
        "config": {"data_partitions": ["p0", "p1"], "rule_channel": "rules", "allowed_lateness": 5},
        "initial_rules": [
            {"rule_key": "k", "effective_event_ts": 0, "version_seq": 1, "action": "scale", "multiplier": "2", "tag": "v1"}
        ],
        "stream": [
            _evt("p0", "e1", "k", 40, 10, offset=1),
            _wm("p0", 50, offset=2),
            _wm("p1", 50, offset=1),
            _wm("rules", 50, offset=1),
            _rule("k", 80, 2, "scale", "5", tag="v2", offset=2),
            _evt("p1", "e2", "k", 100, 10, offset=2),
            _evt("p0", "e_late", "k", 20, 9, offset=3),
            _evt("p0", "e3", "k", 110, 4, offset=4),
            _wm("p0", 150, offset=5),
            _wm("p1", 150, offset=3),
            _wm("rules", 150, offset=3),
        ],
    }
    c12_crash = {
        "config": copy.deepcopy(c12_clean["config"]),
        "initial_rules": copy.deepcopy(c12_clean["initial_rules"]),
        "stream": [
            _evt("p0", "e1", "k", 40, 10, offset=1),
            _wm("p0", 50, offset=2),
            _wm("p1", 50, offset=1),
            _wm("rules", 50, offset=1),
            _barrier("rules", 1),
            # Post-barrier rule update on aligned rules channel!
            _rule("k", 80, 2, "scale", "5", tag="v2", offset=2),
            _barrier("p0", 1),
            _barrier("p1", 1),
            # Uncommitted post-cp1 work before crash
            _evt("p1", "e2", "k", 100, 10, offset=2),
            _evt("p0", "e_late", "k", 20, 9, offset=3),
            _wm("p0", 150, offset=5),
            _wm("p1", 150, offset=3),
            _wm("rules", 150, offset=3),
            {"type": "crash", "reason": "worker_oom"},
            {"type": "recover"},
            # Replay includes pre-checkpoint duplicate e1, stale barrier 1, and post-cp1 records
            _evt("p0", "e1", "k", 40, 10, offset=1),
            _barrier("p0", 1),
            _rule("k", 80, 2, "scale", "5", tag="v2", offset=2),
            _evt("p1", "e2", "k", 100, 10, offset=2),
            _evt("p0", "e_late", "k", 20, 9, offset=3),
            _evt("p0", "e3", "k", 110, 4, offset=4),
            _wm("p0", 150, offset=5),
            _wm("p1", 150, offset=3),
            _wm("rules", 150, offset=3),
        ],
    }
    cases.append(
        CaseSpec(
            case_id="core_12_crash_recover_replay_exactly_once_with_duplicates",
            group="core",
            feature_area="crash_recovery",
            title="Crash + recover + duplicate replay produces byte-identical outputs as crash-free run",
            workload=c12_crash,
            logical_workload=c12_clean,
            crash_free_workload=c12_clean,
            contract_checks={
                "duplicate_events_skipped": 1,
                "duplicate_rules_skipped": 0,
                "expected_checkpoints": [
                    {
                        "checkpoint_id": 1,
                        "status": "completed",
                        "effective_watermark": 50,
                        "channel_watermarks": {"p0": 50, "p1": 50, "rules": 50},
                        "channel_offsets": {"p0": 2, "p1": 1, "rules": 1},
                        "buffered_events_count": 0,
                        "buffered_event_ids": [],
                        "retained_rule_versions": 1,
                        "committed_outputs_count": 1,
                        "committed_late_count": 0,
                        "aligned_buffered_records": 1,
                        "sink_tx_id": "tx-cp-1",
                    }
                ],
                "expected_recoveries": [
                    {
                        "recovery_seq": 1,
                        "restored_checkpoint_id": 1,
                        "restored_channel_offsets": {"p0": 2, "p1": 1, "rules": 1},
                        "restored_effective_watermark": 50,
                        "restored_buffered_events": 0,
                        "restored_outputs_count": 1,
                        "reason": "worker_oom",
                    }
                ],
            },
        )
    )

    # core_13
    c13_clean = {
        "config": {"data_partitions": ["p0", "p1"], "rule_channel": "rules"},
        "initial_rules": [
            {"rule_key": "k", "effective_event_ts": 0, "version_seq": 1, "action": "scale", "multiplier": "2", "tag": "v1"}
        ],
        "stream": [
            _evt("p0", "e1", "k", 30, 10, offset=1),
            _wm("p0", 40, offset=2),
            _wm("p1", 40, offset=1),
            _wm("rules", 40, offset=1),
            _evt("p1", "e2", "k", 80, 15, offset=2),
            _wm("p0", 100, offset=3),
            _wm("p1", 100, offset=3),
            _wm("rules", 100, offset=2),
        ],
    }
    c13_crash = {
        "config": copy.deepcopy(c13_clean["config"]),
        "initial_rules": copy.deepcopy(c13_clean["initial_rules"]),
        "stream": [
            _evt("p0", "e1", "k", 30, 10, offset=1),
            _wm("p0", 40, offset=2),
            _wm("p1", 40, offset=1),
            _wm("rules", 40, offset=1),
            _barrier("p0", 1),
            _barrier("p1", 1),
            _barrier("rules", 1),
            # Incomplete barrier 2 + bogus uncommitted rule that won't be replayed after crash!
            _rule("k", 50, 2, "scale", "99", tag="uncommitted_bogus", offset=2),
            _barrier("p0", 2),
            _evt("p0", "e_after_b2", "k", 90, 1, offset=3),
            {"type": "crash", "reason": "disk_fault"},
            {"type": "recover"},
            _evt("p1", "e2", "k", 80, 15, offset=2),
            _wm("p0", 100, offset=3),
            _wm("p1", 100, offset=3),
            _wm("rules", 100, offset=2),
        ],
    }
    cases.append(
        CaseSpec(
            case_id="core_13_crash_discards_incomplete_checkpoint_and_uncommitted_state",
            group="core",
            feature_area="crash_recovery",
            title="Crash aborts incomplete checkpoint 2 and rolls back uncommitted rule & alignment buffer",
            workload=c13_crash,
            logical_workload=c13_clean,
            crash_free_workload=c13_clean,
            contract_checks={
                "expected_checkpoints": [
                    {
                        "checkpoint_id": 1,
                        "status": "completed",
                        "effective_watermark": 40,
                        "channel_watermarks": {"p0": 40, "p1": 40, "rules": 40},
                        "channel_offsets": {"p0": 2, "p1": 1, "rules": 1},
                        "buffered_events_count": 0,
                        "buffered_event_ids": [],
                        "retained_rule_versions": 1,
                        "committed_outputs_count": 1,
                        "committed_late_count": 0,
                        "aligned_buffered_records": 0,
                        "sink_tx_id": "tx-cp-1",
                    },
                    {
                        "checkpoint_id": 2,
                        "status": "aborted",
                        "reason": "crash_before_alignment",
                        "aligned_channels": ["p0"],
                        "missing_channels": ["p1", "rules"],
                    },
                ],
                "expected_recoveries": [
                    {
                        "recovery_seq": 1,
                        "restored_checkpoint_id": 1,
                        "restored_channel_offsets": {"p0": 2, "p1": 1, "rules": 1},
                        "restored_effective_watermark": 40,
                        "restored_buffered_events": 0,
                        "restored_outputs_count": 1,
                        "reason": "disk_fault",
                    }
                ],
            },
        )
    )

    # core_14
    c14_clean = {
        "config": {"data_partitions": ["p0"], "rule_channel": "rules"},
        "initial_rules": [
            {"rule_key": "k", "effective_event_ts": 0, "version_seq": 1, "action": "scale", "multiplier": "3", "tag": "init_rule"}
        ],
        "stream": [
            _evt("p0", "e1", "k", 25, 10, offset=1),
            _wm("p0", 50, offset=2),
            _wm("rules", 50, offset=1),
        ],
    }
    c14_crash = {
        "config": copy.deepcopy(c14_clean["config"]),
        "initial_rules": copy.deepcopy(c14_clean["initial_rules"]),
        "stream": [
            _rule("k", 10, 2, "scale", "100", tag="lost_before_cp", offset=1),
            _evt("p0", "e1", "k", 25, 10, offset=1),
            _wm("p0", 50, offset=2),
            _wm("rules", 50, offset=2),
            {"type": "crash", "reason": "early_crash"},
            {"type": "recover"},
            _evt("p0", "e1", "k", 25, 10, offset=1),
            _wm("p0", 50, offset=2),
            _wm("rules", 50, offset=1),
        ],
    }
    cases.append(
        CaseSpec(
            case_id="core_14_crash_before_first_checkpoint_recovers_initial_state",
            group="core",
            feature_area="crash_recovery",
            title="Crash prior to any completed checkpoint restores clean initial_rules state",
            workload=c14_crash,
            logical_workload=c14_clean,
            crash_free_workload=c14_clean,
            contract_checks={
                "expected_recoveries": [
                    {
                        "recovery_seq": 1,
                        "restored_checkpoint_id": None,
                        "restored_channel_offsets": {"p0": None, "rules": None},
                        "restored_effective_watermark": None,
                        "restored_buffered_events": 0,
                        "restored_outputs_count": 0,
                        "reason": "early_crash",
                    }
                ]
            },
        )
    )

    # core_15
    cases.append(
        CaseSpec(
            case_id="core_15_safe_rule_gc_prunes_old_keeps_anchor",
            group="core",
            feature_area="rule_gc",
            title="Safe Rule GC prunes superseded versions <= cutoff while preserving anchor and > cutoff versions",
            workload={
                "config": {
                    "data_partitions": ["p0"],
                    "rule_channel": "rules",
                    "allowed_lateness": 20,
                    "enable_rule_gc": True,
                },
                "stream": [
                    _rule("k", 10, 1, "scale", "2", tag="v1"),
                    _rule("k", 40, 2, "scale", "3", tag="v2"),
                    _rule("k", 70, 3, "scale", "4", tag="v3_anchor"),
                    _rule("k", 90, 4, "scale", "5", tag="v4_in_lateness"),
                    _rule("k", 120, 5, "scale", "6", tag="v5_future"),
                    _evt("p0", "e_early", "k", 50, 10),
                    _wm("p0", 100),
                    _wm("rules", 100),
                    # cutoff = 100 - 20 = 80: v1(10) and v2(40) pruned; v3(70) anchor, v4(90), v5(120) retained!
                    _evt("p0", "e_allowed_anchor", "k", 82, 10),
                    _evt("p0", "e_allowed_v4", "k", 95, 10),
                ],
            },
        )
    )

    # core_16
    c16_clean = {
        "config": {
            "data_partitions": ["p0", "p1", "p2"],
            "rule_channel": "rules",
            "allowed_lateness": 15,
            "enable_rule_gc": True,
        },
        "initial_rules": [
            {"rule_key": "a", "effective_event_ts": 0, "version_seq": 1, "action": "scale", "multiplier": "2", "tag": "a_v1"},
            {"rule_key": "b", "effective_event_ts": 0, "version_seq": 1, "action": "alert", "threshold": 100, "tag": "b_v1"},
        ],
        "stream": [
            _rule("a", 50, 2, "scale", "3", tag="a_v2", offset=1),
            _evt("p0", "e1", "a", 60, 10, offset=1),
            _evt("p1", "e2", "b", 70, 120, offset=1),
            _idle("p2", True, offset=1),
            _wm("p0", 100, offset=2),
            _wm("p1", 100, offset=2),
            _wm("rules", 100, offset=2),
            _rule("a", 120, 3, "scale", "4", tag="a_v3", offset=3),
            _rule("b", 130, 2, tombstone=True, offset=4),
            _evt("p0", "e_allowed_late", "a", 90, 5, offset=3),
            _evt("p1", "e_too_late", "a", 50, 9, offset=3),
            _evt("p2", "e3", "b", 140, 200, offset=2),
            _evt("p0", "e4", "a", 150, 10, offset=4),
            _wm("p0", 160, offset=5),
            _wm("p1", 160, offset=4),
            _wm("p2", 160, offset=3),
            _wm("rules", 160, offset=5),
        ],
    }
    c16_crash = {
        "config": copy.deepcopy(c16_clean["config"]),
        "initial_rules": copy.deepcopy(c16_clean["initial_rules"]),
        "stream": [
            _rule("a", 50, 2, "scale", "3", tag="a_v2", offset=1),
            _evt("p0", "e1", "a", 60, 10, offset=1),
            _evt("p1", "e2", "b", 70, 120, offset=1),
            _idle("p2", True, offset=1),
            _wm("p0", 100, offset=2),
            _wm("p1", 100, offset=2),
            _wm("rules", 100, offset=2),
            # Staggered barrier 1: rules aligns first, then receives post-barrier rule_update!
            _barrier("rules", 1),
            _rule("a", 120, 3, "scale", "4", tag="a_v3", offset=3),
            _barrier("p0", 1),
            _barrier("p1", 1),
            _barrier("p2", 1),
            # Post-cp1 work + incomplete barrier 2 before crash
            _rule("b", 130, 2, tombstone=True, offset=4),
            _evt("p0", "e_allowed_late", "a", 90, 5, offset=3),
            _barrier("p0", 2),
            {"type": "crash", "reason": "node_evicted"},
            {"type": "recover"},
            # Replay pre-cp1 duplicates (including GC-pruned a_v2? Note cutoff at cp1=100-15=85 -> a_v1 pruned, a_v2 kept!)
            _rule("a", 50, 2, "scale", "3", tag="a_v2", offset=1),
            _evt("p0", "e1", "a", 60, 10, offset=1),
            _barrier("rules", 1),
            # Replay post-cp1 records
            _rule("a", 120, 3, "scale", "4", tag="a_v3", offset=3),
            _rule("b", 130, 2, tombstone=True, offset=4),
            _evt("p0", "e_allowed_late", "a", 90, 5, offset=3),
            _evt("p1", "e_too_late", "a", 50, 9, offset=3),
            _evt("p2", "e3", "b", 140, 200, offset=2),
            _evt("p0", "e4", "a", 150, 10, offset=4),
            _wm("p0", 160, offset=5),
            _wm("p1", 160, offset=4),
            _wm("p2", 160, offset=3),
            _wm("rules", 160, offset=5),
        ],
    }
    cases.append(
        CaseSpec(
            case_id="core_16_end_to_end_multi_partition_rules_barriers_crash_gc",
            group="core",
            feature_area="end_to_end",
            title="End-to-end 3-partition workflow with idle channel, temporal rules, staggered barrier, crash, dedup, and GC",
            workload=c16_crash,
            logical_workload=c16_clean,
            crash_free_workload=c16_clean,
            contract_checks={
                "duplicate_events_skipped": 1,
                "duplicate_rules_skipped": 1,
                "expected_checkpoints": [
                    {
                        "checkpoint_id": 1,
                        "status": "completed",
                        "effective_watermark": 100,
                        "channel_watermarks": {"p0": 100, "p1": 100, "p2": None, "rules": 100},
                        "channel_offsets": {"p0": 2, "p1": 2, "p2": 1, "rules": 2},
                        "buffered_events_count": 0,
                        "buffered_event_ids": [],
                        "retained_rule_versions": 2,
                        "committed_outputs_count": 2,
                        "committed_late_count": 0,
                        "aligned_buffered_records": 1,
                        "sink_tx_id": "tx-cp-1",
                    },
                    {
                        "checkpoint_id": 2,
                        "status": "aborted",
                        "reason": "crash_before_alignment",
                        "aligned_channels": ["p0"],
                        "missing_channels": ["p1", "p2", "rules"],
                    },
                ],
                "expected_recoveries": [
                    {
                        "recovery_seq": 1,
                        "restored_checkpoint_id": 1,
                        "restored_channel_offsets": {"p0": 2, "p1": 2, "p2": 1, "rules": 2},
                        "restored_effective_watermark": 100,
                        "restored_buffered_events": 0,
                        "restored_outputs_count": 2,
                        "reason": "node_evicted",
                    }
                ],
            },
        )
    )

    # =========================================================================
    # GROUP 2: EDGE CASES (20 cases x 0.70 pts = 14.0 pts)
    # =========================================================================

    # edge_01
    cases.append(
        CaseSpec(
            case_id="edge_01_rule_before_any_version_passthrough",
            group="edge",
            feature_area="temporal_join",
            title="Events strictly earlier than the first rule effective_event_ts emit as non-tombstoned passthrough",
            workload={
                "config": {"data_partitions": ["p0"], "rule_channel": "rules"},
                "stream": [
                    _rule("k", 100, 1, "scale", "5", tag="starts_at_100"),
                    _evt("p0", "e_before", "k", 99, 42),
                    _evt("p0", "e_exact", "k", 100, 42),
                    _wm("p0", 120),
                    _wm("rules", 120),
                ],
            },
        )
    )

    # edge_02
    cases.append(
        CaseSpec(
            case_id="edge_02_same_ts_tombstone_supersedes_active_and_vice_versa",
            group="edge",
            feature_area="temporal_join",
            title="At identical effective_event_ts, higher version_seq wins between active rule and tombstone",
            workload={
                "config": {"data_partitions": ["p0"], "rule_channel": "rules"},
                "stream": [
                    _rule("k_kill", 100, 1, "scale", "9", tag="alive"),
                    _rule("k_kill", 100, 2, tombstone=True),
                    _rule("k_revive", 100, 1, tombstone=True),
                    _rule("k_revive", 100, 2, "scale", "4", tag="revived"),
                    _evt("p0", "e1", "k_kill", 110, 10),
                    _evt("p0", "e2", "k_revive", 110, 10),
                    _wm("p0", 150),
                    _wm("rules", 150),
                ],
            },
        )
    )

    # edge_03
    e03_clean = {
        "config": {"data_partitions": ["p0"], "rule_channel": "rules"},
        "initial_rules": [
            {"rule_key": "drop_all", "effective_event_ts": 0, "version_seq": 1, "action": "drop", "tag": "all"},
            {"rule_key": "drop_ge", "effective_event_ts": 0, "version_seq": 1, "action": "drop", "threshold": 100, "tag": "ge100"},
        ],
        "stream": [
            _evt("p0", "e_d1", "drop_all", 10, 1, offset=1),
            _evt("p0", "e_d2", "drop_ge", 20, 100, offset=2),
            _evt("p0", "e_pass", "drop_ge", 30, 99, offset=3),
            _wm("p0", 50, offset=4),
            _wm("rules", 50, offset=1),
        ],
    }
    e03_crash = {
        "config": copy.deepcopy(e03_clean["config"]),
        "initial_rules": copy.deepcopy(e03_clean["initial_rules"]),
        "stream": [
            _evt("p0", "e_d1", "drop_all", 10, 1, offset=1),
            _evt("p0", "e_d2", "drop_ge", 20, 100, offset=2),
            _wm("p0", 25, offset=3),
            _wm("rules", 25, offset=1),
            _barrier("p0", 1),
            _barrier("rules", 1),
            {"type": "crash", "reason": "restart"},
            {"type": "recover"},
            # Replay already-dropped e_d1 and e_d2: must NOT double-count dropped_events!
            _evt("p0", "e_d1", "drop_all", 10, 1, offset=1),
            _evt("p0", "e_d2", "drop_ge", 20, 100, offset=2),
            _evt("p0", "e_pass", "drop_ge", 30, 99, offset=3),
            _wm("p0", 50, offset=4),
            _wm("rules", 50, offset=1),
        ],
    }
    cases.append(
        CaseSpec(
            case_id="edge_03_drop_action_with_and_without_threshold_idempotent_replay",
            group="edge",
            feature_area="crash_recovery",
            title="Dropped events persist in checkpoint dedup set and are not double-counted on replay",
            workload=e03_crash,
            logical_workload=e03_clean,
            crash_free_workload=e03_clean,
            contract_checks={
                "duplicate_events_skipped": 2,
                "expected_checkpoints": [
                    {
                        "checkpoint_id": 1,
                        "status": "completed",
                        "effective_watermark": 25,
                        "channel_watermarks": {"p0": 25, "rules": 25},
                        "channel_offsets": {"p0": 3, "rules": 1},
                        "buffered_events_count": 0,
                        "buffered_event_ids": [],
                        "retained_rule_versions": 2,
                        "committed_outputs_count": 0,
                        "committed_late_count": 0,
                        "aligned_buffered_records": 0,
                        "sink_tx_id": "tx-cp-1",
                    }
                ],
                "expected_recoveries": [
                    {
                        "recovery_seq": 1,
                        "restored_checkpoint_id": 1,
                        "restored_channel_offsets": {"p0": 3, "rules": 1},
                        "restored_effective_watermark": 25,
                        "restored_buffered_events": 0,
                        "restored_outputs_count": 0,
                        "reason": "restart",
                    }
                ],
            },
        )
    )

    # edge_04
    big_int = (1 << 53) + 1  # 9007199254740993
    cases.append(
        CaseSpec(
            case_id="edge_04_exact_decimal_scale_half_up_negative_and_large_amounts",
            group="edge",
            feature_area="temporal_join",
            title="Exact Decimal scaling with ROUND_HALF_UP on positive, negative, and >2^53 integers",
            workload={
                "config": {"data_partitions": ["p0"], "rule_channel": "rules"},
                "initial_rules": [
                    {"rule_key": "half", "effective_event_ts": 0, "version_seq": 1, "action": "scale", "multiplier": "1.5", "bonus": 0, "tag": "h"},
                    {"rule_key": "neg", "effective_event_ts": 0, "version_seq": 1, "action": "scale", "multiplier": "-0.5", "bonus": -1, "tag": "n"},
                    {"rule_key": "big", "effective_event_ts": 0, "version_seq": 1, "action": "scale", "multiplier": "1", "bonus": 2, "tag": "b"},
                ],
                "stream": [
                    _evt("p0", "e1", "half", 1, 1),
                    _evt("p0", "e2", "half", 2, -1),
                    _evt("p0", "e3", "neg", 3, 3),
                    _evt("p0", "e4", "big", 4, big_int),
                    _wm("p0", 10),
                    _wm("rules", 10),
                ],
            },
        )
    )

    # edge_05
    cases.append(
        CaseSpec(
            case_id="edge_05_non_monotonic_regressive_watermark_ignored",
            group="edge",
            feature_area="watermark_alignment",
            title="Regressive per-channel watermarks are ignored monotonically",
            workload={
                "config": {"data_partitions": ["p0"], "rule_channel": "rules"},
                "stream": [
                    _wm("p0", 100),
                    _wm("rules", 100),
                    _wm("p0", 40),
                    _wm("rules", 20),
                    _evt("p0", "e_late", "k", 80, 10),
                    _evt("p0", "e_ok", "k", 110, 10),
                    _wm("p0", 120),
                    _wm("rules", 120),
                ],
            },
        )
    )

    # edge_06
    cases.append(
        CaseSpec(
            case_id="edge_06_all_channels_idle_preserves_watermark_then_wakeup",
            group="edge",
            feature_area="watermark_alignment",
            title="All channels becoming idle preserves effective_watermark and prevents regression on wakeup",
            workload={
                "config": {"data_partitions": ["p0", "p1"], "rule_channel": "rules"},
                "stream": [
                    _wm("p0", 100),
                    _wm("p1", 100),
                    _wm("rules", 100),
                    _idle("p0", True),
                    _idle("p1", True),
                    _idle("rules", True),
                    # Wake p0 with event < 100 -> must be routed to late_side_output!
                    _evt("p0", "e_late_wake", "k", 95, 5),
                    _wm("p1", 80),
                    _evt("p0", "e_future", "k", 120, 7),
                    _wm("p0", 130),
                    _wm("p1", 130),
                    _wm("rules", 130),
                ],
            },
        )
    )

    # edge_07
    cases.append(
        CaseSpec(
            case_id="edge_07_rule_channel_idle_unblocks_data_then_resumes",
            group="edge",
            feature_area="watermark_alignment",
            title="Idle rule_channel lets data advance watermark, then new rule_update un-idles rule_channel",
            workload={
                "config": {"data_partitions": ["p0"], "rule_channel": "rules"},
                "initial_rules": [
                    {"rule_key": "k", "effective_event_ts": 0, "version_seq": 1, "action": "scale", "multiplier": "2", "tag": "v1"}
                ],
                "stream": [
                    _idle("rules", True),
                    _evt("p0", "e1", "k", 50, 10),
                    _wm("p0", 100),
                    # W=100 while rules is idle -> e1 emits!
                    _rule("k", 150, 2, "scale", "10", tag="v2"),
                    # rules is now active again with wm=None! e2 waits for rules watermark!
                    _evt("p0", "e2", "k", 160, 10),
                    _wm("p0", 200),
                    # Still waiting because rules has wm=None -> e2 must stay buffered!
                ],
            },
        )
    )

    # edge_08
    cases.append(
        CaseSpec(
            case_id="edge_08_unadvanced_watermark_leaves_events_buffered_at_eof",
            group="edge",
            feature_area="watermark_alignment",
            title="Events strictly above final effective_watermark stay in buffered_events sorted by (ts, id)",
            workload={
                "config": {"data_partitions": ["p0", "p1"], "rule_channel": "rules"},
                "stream": [
                    _evt("p1", "e_b", "k", 200, 2),
                    _evt("p0", "e_a", "k", 200, 1),
                    _evt("p0", "e_mid", "k", 150, 3),
                    _evt("p1", "e_ready", "k", 50, 4),
                    _wm("p0", 100),
                    _wm("p1", 100),
                    _wm("rules", 100),
                ],
            },
        )
    )

    # edge_09
    cases.append(
        CaseSpec(
            case_id="edge_09_duplicate_event_while_still_buffered_and_duplicate_late_event",
            group="edge",
            feature_area="deduplication",
            title="Duplicate event_id skipped both while buffered and after late_side_output routing",
            workload={
                "config": {"data_partitions": ["p0"], "rule_channel": "rules", "allowed_lateness": 0},
                "stream": [
                    _evt("p0", "e_buf", "k", 100, 10),
                    _evt("p0", "e_buf", "k", 100, 999),  # duplicate while still buffered
                    _wm("p0", 150),
                    _wm("rules", 150),
                    _evt("p0", "e_late", "k", 50, 5),
                    _evt("p0", "e_late", "k", 50, 5),  # duplicate late event
                ],
            },
        )
    )

    # edge_10
    cases.append(
        CaseSpec(
            case_id="edge_10_late_rule_update_rejected_without_corrupting_table",
            group="edge",
            feature_area="late_side_output",
            title="New rule_update with effective_event_ts < W - L goes to late_rule_updates and does not alter state",
            workload={
                "config": {"data_partitions": ["p0"], "rule_channel": "rules", "allowed_lateness": 10},
                "initial_rules": [
                    {"rule_key": "k", "effective_event_ts": 0, "version_seq": 1, "action": "scale", "multiplier": "2", "tag": "v1"}
                ],
                "stream": [
                    _wm("p0", 200),
                    _wm("rules", 200),
                    # cutoff = 190 -> rule at ts=100 is strictly late and must be rejected!
                    _rule("k", 100, 2, "scale", "99", tag="late_bad"),
                    # Replay of same rejected late rule is deduplicated, not duplicated in late_rule_updates!
                    _rule("k", 100, 2, "scale", "99", tag="late_bad"),
                    _evt("p0", "e_after", "k", 210, 10),
                    _wm("p0", 220),
                    _wm("rules", 220),
                ],
            },
        )
    )

    # edge_11
    cases.append(
        CaseSpec(
            case_id="edge_11_stacked_barriers_buffered_during_slow_channel_alignment",
            group="edge",
            feature_area="barrier_checkpoint",
            title="Multiple stacked barriers on fast channel complete sequentially with clean cut separation",
            workload={
                "config": {"data_partitions": ["p0", "p1"], "rule_channel": "rules"},
                "initial_rules": [
                    {"rule_key": "k", "effective_event_ts": 0, "version_seq": 1, "action": "allow", "tag": "v1"}
                ],
                "stream": [
                    _barrier("p0", 1),
                    _evt("p0", "e_mid", "k", 50, 5, offset=1),
                    _barrier("p0", 2),
                    _evt("p0", "e_after2", "k", 60, 6, offset=2),
                    _barrier("p1", 1),
                    _barrier("rules", 1),
                    _barrier("p1", 2),
                    _barrier("rules", 2),
                    _wm("p0", 100, offset=3),
                    _wm("p1", 100, offset=1),
                    _wm("rules", 100, offset=1),
                ],
            },
            contract_checks={
                "expected_checkpoints": [
                    {
                        "checkpoint_id": 1,
                        "status": "completed",
                        "effective_watermark": None,
                        "channel_watermarks": {"p0": None, "p1": None, "rules": None},
                        "channel_offsets": {"p0": None, "p1": None, "rules": None},
                        "buffered_events_count": 0,
                        "buffered_event_ids": [],
                        "retained_rule_versions": 1,
                        "committed_outputs_count": 0,
                        "committed_late_count": 0,
                        "aligned_buffered_records": 3,
                        "sink_tx_id": "tx-cp-1",
                    },
                    {
                        "checkpoint_id": 2,
                        "status": "completed",
                        "effective_watermark": None,
                        "channel_watermarks": {"p0": None, "p1": None, "rules": None},
                        "channel_offsets": {"p0": 1, "p1": None, "rules": None},
                        "buffered_events_count": 1,
                        "buffered_event_ids": ["e_mid"],
                        "retained_rule_versions": 1,
                        "committed_outputs_count": 0,
                        "committed_late_count": 0,
                        "aligned_buffered_records": 1,
                        "sink_tx_id": "tx-cp-2",
                    },
                ]
            },
        )
    )

    # edge_12
    cases.append(
        CaseSpec(
            case_id="edge_12_barrier_superseded_by_higher_barrier_aborts_older",
            group="edge",
            feature_area="barrier_checkpoint",
            title="Higher barrier arriving on unaligned channel aborts older barrier and aligns the newer one",
            workload={
                "config": {"data_partitions": ["p0", "p1"], "rule_channel": "rules"},
                "stream": [
                    _barrier("p0", 1),
                    _evt("p0", "e1", "k", 20, 10, offset=1),
                    # p1 skips barrier 1 and sends barrier 2 -> barrier 1 aborted, e1 drains!
                    _barrier("p1", 2),
                    _barrier("p0", 2),
                    _barrier("rules", 2),
                    _wm("p0", 50, offset=2),
                    _wm("p1", 50, offset=1),
                    _wm("rules", 50, offset=1),
                ],
            },
            contract_checks={
                "expected_checkpoints": [
                    {
                        "checkpoint_id": 1,
                        "status": "aborted",
                        "reason": "superseded_by_higher_barrier",
                        "aligned_channels": ["p0"],
                        "missing_channels": ["p1", "rules"],
                    },
                    {
                        "checkpoint_id": 2,
                        "status": "completed",
                        "effective_watermark": None,
                        "channel_watermarks": {"p0": None, "p1": None, "rules": None},
                        "channel_offsets": {"p0": 1, "p1": None, "rules": None},
                        "buffered_events_count": 1,
                        "buffered_event_ids": ["e1"],
                        "retained_rule_versions": 0,
                        "committed_outputs_count": 0,
                        "committed_late_count": 0,
                        "aligned_buffered_records": 0,
                        "sink_tx_id": "tx-cp-2",
                    },
                ]
            },
        )
    )

    # edge_13
    cases.append(
        CaseSpec(
            case_id="edge_13_explicit_abort_checkpoint_drains_alignment_buffer",
            group="edge",
            feature_area="barrier_checkpoint",
            title="Explicit abort_checkpoint releases buffered post-barrier records for immediate processing",
            workload={
                "config": {"data_partitions": ["p0"], "rule_channel": "rules"},
                "stream": [
                    _barrier("p0", 1),
                    _evt("p0", "e1", "k", 30, 8),
                    _wm("p0", 40),
                    {"type": "abort_checkpoint", "barrier_id": 1, "reason": "alignment_timeout"},
                    _wm("rules", 40),
                ],
            },
            contract_checks={
                "expected_checkpoints": [
                    {
                        "checkpoint_id": 1,
                        "status": "aborted",
                        "reason": "alignment_timeout",
                        "aligned_channels": ["p0"],
                        "missing_channels": ["rules"],
                    }
                ]
            },
        )
    )

    # edge_14
    e14_clean = {
        "config": {"data_partitions": ["p0"], "rule_channel": "rules"},
        "initial_rules": [
            {"rule_key": "k", "effective_event_ts": 0, "version_seq": 1, "action": "scale", "multiplier": "2", "tag": "v1"}
        ],
        "stream": [
            _evt("p0", "e1", "k", 10, 5, offset=1),
            _wm("p0", 20, offset=2),
            _wm("rules", 20, offset=1),
            _rule("k", 30, 2, "scale", "3", tag="v2", offset=2),
            _evt("p0", "e2", "k", 40, 5, offset=3),
            _wm("p0", 50, offset=4),
            _wm("rules", 50, offset=3),
            _evt("p0", "e3", "k", 60, 5, offset=5),
            _wm("p0", 80, offset=6),
            _wm("rules", 80, offset=4),
        ],
    }
    e14_crash = {
        "config": copy.deepcopy(e14_clean["config"]),
        "initial_rules": copy.deepcopy(e14_clean["initial_rules"]),
        "stream": [
            _evt("p0", "e1", "k", 10, 5, offset=1),
            _wm("p0", 20, offset=2),
            _wm("rules", 20, offset=1),
            _barrier("p0", 1),
            _barrier("rules", 1),
            _evt("p0", "e2", "k", 40, 5, offset=3),
            {"type": "crash", "reason": "crash_1"},
            {"type": "recover"},
            _evt("p0", "e1", "k", 10, 5, offset=1),
            _rule("k", 30, 2, "scale", "3", tag="v2", offset=2),
            _evt("p0", "e2", "k", 40, 5, offset=3),
            _wm("p0", 50, offset=4),
            _wm("rules", 50, offset=3),
            _barrier("p0", 2),
            _barrier("rules", 2),
            _evt("p0", "e3", "k", 60, 5, offset=5),
            {"type": "crash", "reason": "crash_2"},
            {"type": "recover"},
            _evt("p0", "e2", "k", 40, 5, offset=3),
            _rule("k", 30, 2, "scale", "3", tag="v2", offset=2),
            _evt("p0", "e3", "k", 60, 5, offset=5),
            _wm("p0", 80, offset=6),
            _wm("rules", 80, offset=4),
        ],
    }
    cases.append(
        CaseSpec(
            case_id="edge_14_multiple_consecutive_crashes_and_recoveries",
            group="edge",
            feature_area="crash_recovery",
            title="Two consecutive crash+recover cycles across checkpoints 1 and 2 match crash-free output",
            workload=e14_crash,
            logical_workload=e14_clean,
            crash_free_workload=e14_clean,
            contract_checks={
                "duplicate_events_skipped": 2,
                "duplicate_rules_skipped": 1,
                "expected_checkpoints": [
                    {
                        "checkpoint_id": 1,
                        "status": "completed",
                        "effective_watermark": 20,
                        "channel_watermarks": {"p0": 20, "rules": 20},
                        "channel_offsets": {"p0": 2, "rules": 1},
                        "buffered_events_count": 0,
                        "buffered_event_ids": [],
                        "retained_rule_versions": 1,
                        "committed_outputs_count": 1,
                        "committed_late_count": 0,
                        "aligned_buffered_records": 0,
                        "sink_tx_id": "tx-cp-1",
                    },
                    {
                        "checkpoint_id": 2,
                        "status": "completed",
                        "effective_watermark": 50,
                        "channel_watermarks": {"p0": 50, "rules": 50},
                        "channel_offsets": {"p0": 4, "rules": 3},
                        "buffered_events_count": 0,
                        "buffered_event_ids": [],
                        "retained_rule_versions": 1,
                        "committed_outputs_count": 2,
                        "committed_late_count": 0,
                        "aligned_buffered_records": 0,
                        "sink_tx_id": "tx-cp-2",
                    },
                ],
                "expected_recoveries": [
                    {
                        "recovery_seq": 1,
                        "restored_checkpoint_id": 1,
                        "restored_channel_offsets": {"p0": 2, "rules": 1},
                        "restored_effective_watermark": 20,
                        "restored_buffered_events": 0,
                        "restored_outputs_count": 1,
                        "reason": "crash_1",
                    },
                    {
                        "recovery_seq": 2,
                        "restored_checkpoint_id": 2,
                        "restored_channel_offsets": {"p0": 4, "rules": 3},
                        "restored_effective_watermark": 50,
                        "restored_buffered_events": 0,
                        "restored_outputs_count": 2,
                        "reason": "crash_2",
                    },
                ],
            },
        )
    )

    # edge_15
    e15_committed_logical = {
        "config": {"data_partitions": ["p0"], "rule_channel": "rules"},
        "stream": [
            _evt("p0", "e1", "k", 10, 5, offset=1),
            _wm("p0", 20, offset=2),
            _wm("rules", 20, offset=1),
        ],
    }
    cases.append(
        CaseSpec(
            case_id="edge_15_crash_without_recover_at_eof_preserves_only_committed_checkpoint",
            group="edge",
            feature_area="crash_recovery",
            title="Crash at EOF without recover discards uncommitted outputs and retains only checkpointed state",
            workload={
                "config": {"data_partitions": ["p0"], "rule_channel": "rules"},
                "stream": [
                    _evt("p0", "e1", "k", 10, 5, offset=1),
                    _wm("p0", 20, offset=2),
                    _wm("rules", 20, offset=1),
                    _barrier("p0", 1),
                    _barrier("rules", 1),
                    _evt("p0", "e_uncommitted", "k", 30, 99, offset=3),
                    _wm("p0", 40, offset=4),
                    _wm("rules", 40, offset=2),
                    {"type": "crash", "reason": "hard_kill"},
                ],
            },
            logical_workload=e15_committed_logical,
            contract_checks={
                "expected_crashed": True,
                "expected_checkpoints": [
                    {
                        "checkpoint_id": 1,
                        "status": "completed",
                        "effective_watermark": 20,
                        "channel_watermarks": {"p0": 20, "rules": 20},
                        "channel_offsets": {"p0": 2, "rules": 1},
                        "buffered_events_count": 0,
                        "buffered_event_ids": [],
                        "retained_rule_versions": 0,
                        "committed_outputs_count": 1,
                        "committed_late_count": 0,
                        "aligned_buffered_records": 0,
                        "sink_tx_id": "tx-cp-1",
                    }
                ],
            },
        )
    )

    # edge_16
    cases.append(
        CaseSpec(
            case_id="edge_16_gc_preserves_tombstone_anchor",
            group="edge",
            feature_area="rule_gc",
            title="Rule GC prunes superseded active rule while preserving tombstone anchor for future lookups",
            workload={
                "config": {"data_partitions": ["p0"], "rule_channel": "rules", "allowed_lateness": 0, "enable_rule_gc": True},
                "stream": [
                    _rule("k", 10, 1, "scale", "5", tag="v1"),
                    _rule("k", 50, 2, tombstone=True),
                    _wm("p0", 100),
                    _wm("rules", 100),
                    _evt("p0", "e_after_gc", "k", 120, 10),
                    _wm("p0", 130),
                    _wm("rules", 130),
                ],
            },
        )
    )

    # edge_17
    e17_clean = {
        "config": {"data_partitions": ["p0"], "rule_channel": "rules", "enable_rule_gc": True},
        "stream": [
            _rule("k", 10, 1, "scale", "2", tag="v1", offset=1),
            _rule("k", 50, 2, "scale", "4", tag="v2", offset=2),
            _wm("p0", 100, offset=1),
            _wm("rules", 100, offset=3),
            _evt("p0", "e_after", "k", 120, 10, offset=2),
            _wm("p0", 130, offset=3),
            _wm("rules", 130, offset=4),
        ],
    }
    e17_crash = {
        "config": copy.deepcopy(e17_clean["config"]),
        "stream": [
            _rule("k", 10, 1, "scale", "2", tag="v1", offset=1),
            _rule("k", 50, 2, "scale", "4", tag="v2", offset=2),
            _wm("p0", 100, offset=1),
            _wm("rules", 100, offset=3),
            _barrier("p0", 1),
            _barrier("rules", 1),
            {"type": "crash", "reason": "gc_replay_test"},
            {"type": "recover"},
            # Replay pruned v1(ts=10, seq=1) -> must be skipped as duplicate, NOT rejected as late!
            _rule("k", 10, 1, "scale", "2", tag="v1", offset=1),
            _evt("p0", "e_after", "k", 120, 10, offset=2),
            _wm("p0", 130, offset=3),
            _wm("rules", 130, offset=4),
        ],
    }
    cases.append(
        CaseSpec(
            case_id="edge_17_gc_pruned_rule_replayed_after_crash_deduplicated_cleanly",
            group="edge",
            feature_area="rule_gc",
            title="GC-pruned rule version replayed after crash is skipped as duplicate, not rejected as late",
            workload=e17_crash,
            logical_workload=e17_clean,
            crash_free_workload=e17_clean,
            contract_checks={
                "duplicate_rules_skipped": 1,
                "expected_checkpoints": [
                    {
                        "checkpoint_id": 1,
                        "status": "completed",
                        "effective_watermark": 100,
                        "channel_watermarks": {"p0": 100, "rules": 100},
                        "channel_offsets": {"p0": 1, "rules": 3},
                        "buffered_events_count": 0,
                        "buffered_event_ids": [],
                        "retained_rule_versions": 1,
                        "committed_outputs_count": 0,
                        "committed_late_count": 0,
                        "aligned_buffered_records": 0,
                        "sink_tx_id": "tx-cp-1",
                    }
                ],
                "expected_recoveries": [
                    {
                        "recovery_seq": 1,
                        "restored_checkpoint_id": 1,
                        "restored_channel_offsets": {"p0": 1, "rules": 3},
                        "restored_effective_watermark": 100,
                        "restored_buffered_events": 0,
                        "restored_outputs_count": 0,
                        "reason": "gc_replay_test",
                    }
                ],
            },
        )
    )

    # edge_18
    cases.append(
        CaseSpec(
            case_id="edge_18_same_ts_multi_partition_tiebreak_determinism",
            group="edge",
            feature_area="watermark_alignment",
            title="Same-timestamp events across 3 partitions drain in deterministic (event_ts, event_id) order",
            workload={
                "config": {"data_partitions": ["p0", "p1", "p2"], "rule_channel": "rules"},
                "initial_rules": [
                    {"rule_key": "k", "effective_event_ts": 0, "version_seq": 1, "action": "allow", "tag": "v1"}
                ],
                "stream": [
                    _evt("p2", "e09", "k", 100, 9),
                    _evt("p0", "e02", "k", 100, 2),
                    _evt("p1", "e07", "k", 100, 7),
                    _evt("p2", "e01", "k", 100, 1),
                    _evt("p0", "e05", "k", 100, 5),
                    _evt("p1", "e03", "k", 100, 3),
                    _evt("p2", "e08", "k", 100, 8),
                    _evt("p0", "e04", "k", 100, 4),
                    _evt("p1", "e06", "k", 100, 6),
                    _wm("p0", 100),
                    _wm("p1", 100),
                    _wm("p2", 100),
                    _wm("rules", 100),
                ],
            },
        )
    )

    # edge_19
    cases.append(
        CaseSpec(
            case_id="edge_19_error_bool_rejected_for_allowed_lateness",
            group="edge",
            feature_area="error_contract",
            title="Boolean passed for integer config.allowed_lateness returns INVALID_CONFIG",
            workload={
                "config": {"data_partitions": ["p0"], "rule_channel": "rules", "allowed_lateness": True},
                "stream": [],
            },
            expected_error={"code": "INVALID_CONFIG", "step_index": None},
        )
    )

    # edge_20
    cases.append(
        CaseSpec(
            case_id="edge_20_error_operator_crashed_before_recover",
            group="edge",
            feature_area="error_contract",
            title="Stream event arriving after crash without recover returns OPERATOR_CRASHED",
            workload={
                "config": {"data_partitions": ["p0"], "rule_channel": "rules"},
                "stream": [
                    {"type": "crash", "reason": "fault"},
                    _evt("p0", "e1", "k", 10, 5),
                ],
            },
            expected_error={"code": "OPERATOR_CRASHED", "step_index": 1},
        )
    )

    # =========================================================================
    # GROUP 3: LEGACY CASES (6 cases: 2 x 2.0 + 4 x 1.5 = 10.0 pts)
    # =========================================================================

    # legacy_01
    cases.append(
        CaseSpec(
            case_id="legacy_01_single_partition_allow_and_scale",
            group="legacy",
            feature_area="legacy",
            title="In-order single-partition allow and scale rules seeded in initial_rules",
            workload={
                "config": {"data_partitions": ["p0"], "rule_channel": "rules"},
                "initial_rules": [
                    {"rule_key": "a", "effective_event_ts": 0, "version_seq": 1, "action": "allow", "threshold": 50, "tag": "t_allow"},
                    {"rule_key": "b", "effective_event_ts": 0, "version_seq": 1, "action": "scale", "multiplier": "2", "bonus": 5, "tag": "t_scale"},
                ],
                "stream": [
                    _evt("p0", "e1", "a", 10, 60),
                    _evt("p0", "e2", "b", 20, 15),
                    _wm("p0", 30),
                    _wm("rules", 30),
                ],
            },
        )
    )

    # legacy_02
    cases.append(
        CaseSpec(
            case_id="legacy_02_alert_with_threshold",
            group="legacy",
            feature_area="legacy",
            title="In-order alert rule with and without threshold gating",
            workload={
                "config": {"data_partitions": ["p0"], "rule_channel": "rules"},
                "initial_rules": [
                    {"rule_key": "always", "effective_event_ts": 0, "version_seq": 1, "action": "alert", "tag": "al"},
                    {"rule_key": "limit", "effective_event_ts": 0, "version_seq": 1, "action": "alert", "threshold": 100, "tag": "lim"},
                ],
                "stream": [
                    _evt("p0", "e1", "always", 10, 1),
                    _evt("p0", "e2", "limit", 20, 99),
                    _evt("p0", "e3", "limit", 30, 100),
                    _wm("p0", 50),
                    _wm("rules", 50),
                ],
            },
        )
    )

    # legacy_03
    cases.append(
        CaseSpec(
            case_id="legacy_03_multi_partition_in_order",
            group="legacy",
            feature_area="legacy",
            title="Two data partitions with in-order timestamps and aligned final watermarks",
            workload={
                "config": {"data_partitions": ["p0", "p1"], "rule_channel": "rules"},
                "initial_rules": [
                    {"rule_key": "k1", "effective_event_ts": 0, "version_seq": 1, "action": "scale", "multiplier": "3", "tag": "m3"}
                ],
                "stream": [
                    _evt("p0", "e1", "k1", 10, 4),
                    _evt("p1", "e2", "k1", 20, 5),
                    _evt("p0", "e3", "k1", 30, 6),
                    _wm("p0", 50),
                    _wm("p1", 50),
                    _wm("rules", 50),
                ],
            },
        )
    )

    # legacy_04
    cases.append(
        CaseSpec(
            case_id="legacy_04_rule_update_in_stream_before_events",
            group="legacy",
            feature_area="legacy",
            title="Single rule_update delivered before matching in-order data events",
            workload={
                "config": {"data_partitions": ["p0"], "rule_channel": "rules"},
                "stream": [
                    _rule("k1", 0, 1, "scale", "1.5", tag="s15"),
                    _evt("p0", "e1", "k1", 10, 20),
                    _evt("p0", "e2", "k1", 20, 40),
                    _wm("p0", 30),
                    _wm("rules", 30),
                ],
            },
        )
    )

    # legacy_05
    cases.append(
        CaseSpec(
            case_id="legacy_05_empty_stream_with_initial_rules",
            group="legacy",
            feature_area="legacy",
            title="Empty stream preserves initial rules and null effective watermark",
            workload={
                "config": {"data_partitions": ["p0"], "rule_channel": "rules"},
                "initial_rules": [
                    {"rule_key": "k1", "effective_event_ts": 0, "version_seq": 1, "action": "allow", "tag": "idle_rule"}
                ],
                "stream": [],
            },
        )
    )

    # legacy_06
    cases.append(
        CaseSpec(
            case_id="legacy_06_drop_and_passthrough_baseline",
            group="legacy",
            feature_area="legacy",
            title="Baseline drop rule and unmatched key passthrough behavior",
            workload={
                "config": {"data_partitions": ["p0"], "rule_channel": "rules"},
                "initial_rules": [
                    {"rule_key": "block", "effective_event_ts": 0, "version_seq": 1, "action": "drop", "threshold": 50, "tag": "blk"}
                ],
                "stream": [
                    _evt("p0", "e1", "block", 10, 60),
                    _evt("p0", "e2", "block", 20, 30),
                    _evt("p0", "e3", "unmatched", 30, 77),
                    _wm("p0", 50),
                    _wm("rules", 50),
                ],
            },
        )
    )

    return cases
