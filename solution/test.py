from __future__ import annotations

import copy
import random
import unittest

import engine


class TestTemporalRulesAndRecovery(unittest.TestCase):
    """18 regression tests covering temporal joins, watermarks, barriers, recovery, and GC."""

    def test_01_temporal_join_selects_historical_version(self) -> None:
        workload = {
            "config": {"data_partitions": ["p0"], "rule_channel": "rules"},
            "stream": [
                {"type": "rule_update", "rule_key": "k", "effective_event_ts": 0, "version_seq": 1, "action": "scale", "multiplier": 2, "tag": "v1"},
                {"type": "rule_update", "rule_key": "k", "effective_event_ts": 100, "version_seq": 2, "action": "scale", "multiplier": 5, "tag": "v2"},
                {"type": "event", "channel": "p0", "event_id": "e1", "key": "k", "event_ts": 50, "payload": {"amount": 10}},
                {"type": "event", "channel": "p0", "event_id": "e2", "key": "k", "event_ts": 100, "payload": {"amount": 10}},
                {"type": "event", "channel": "p0", "event_id": "e3", "key": "k", "event_ts": 150, "payload": {"amount": 10}},
                {"type": "watermark", "channel": "p0", "ts": 200},
                {"type": "watermark", "channel": "rules", "ts": 200},
            ],
        }
        res = engine.run(workload)
        self.assertTrue(res["ok"])
        self.assertEqual([(r["event_id"], r["output_amount"], r["rule_tag"]) for r in res["outputs"]], [
            ("e1", 20, "v1"),
            ("e2", 50, "v2"),
            ("e3", 50, "v2"),
        ])

    def test_02_event_buffers_for_out_of_order_rule_update(self) -> None:
        workload = {
            "config": {"data_partitions": ["p0"], "rule_channel": "rules"},
            "initial_rules": [
                {"rule_key": "k", "effective_event_ts": 0, "version_seq": 1, "action": "scale", "multiplier": 1, "tag": "v1"}
            ],
            "stream": [
                {"type": "event", "channel": "p0", "event_id": "e1", "key": "k", "event_ts": 120, "payload": {"amount": 10}},
                {"type": "watermark", "channel": "p0", "ts": 150},
                {"type": "watermark", "channel": "rules", "ts": 50},
                {"type": "rule_update", "rule_key": "k", "effective_event_ts": 100, "version_seq": 2, "action": "scale", "multiplier": 4, "tag": "v2"},
                {"type": "watermark", "channel": "rules", "ts": 150},
            ],
        }
        res = engine.run(workload)
        self.assertTrue(res["ok"])
        self.assertEqual(res["outputs"][0]["output_amount"], 40)
        self.assertEqual(res["outputs"][0]["rule_tag"], "v2")

    def test_03_same_timestamp_rule_version_seq_tiebreak(self) -> None:
        workload = {
            "config": {"data_partitions": ["p0"], "rule_channel": "rules"},
            "stream": [
                {"type": "rule_update", "rule_key": "k", "effective_event_ts": 50, "version_seq": 3, "action": "scale", "multiplier": 3, "tag": "seq3"},
                {"type": "rule_update", "rule_key": "k", "effective_event_ts": 50, "version_seq": 1, "action": "scale", "multiplier": 1, "tag": "seq1"},
                {"type": "rule_update", "rule_key": "k", "effective_event_ts": 50, "version_seq": 2, "action": "scale", "multiplier": 2, "tag": "seq2"},
                {"type": "event", "channel": "p0", "event_id": "e1", "key": "k", "event_ts": 60, "payload": {"amount": 10}},
                {"type": "watermark", "channel": "p0", "ts": 100},
                {"type": "watermark", "channel": "rules", "ts": 100},
            ],
        }
        res = engine.run(workload)
        self.assertTrue(res["ok"])
        self.assertEqual(res["outputs"][0]["rule_version_seq"], 3)
        self.assertEqual(res["outputs"][0]["output_amount"], 30)

    def test_04_rule_tombstone_and_reactivation(self) -> None:
        workload = {
            "config": {"data_partitions": ["p0"], "rule_channel": "rules"},
            "stream": [
                {"type": "rule_update", "rule_key": "k", "effective_event_ts": 10, "version_seq": 1, "action": "scale", "multiplier": 3, "tag": "v1"},
                {"type": "rule_update", "rule_key": "k", "effective_event_ts": 100, "version_seq": 2, "tombstone": True},
                {"type": "rule_update", "rule_key": "k", "effective_event_ts": 200, "version_seq": 3, "action": "scale", "multiplier": 5, "tag": "v3"},
                {"type": "event", "channel": "p0", "event_id": "e0", "key": "k", "event_ts": 5, "payload": {"amount": 10}},
                {"type": "event", "channel": "p0", "event_id": "e1", "key": "k", "event_ts": 50, "payload": {"amount": 10}},
                {"type": "event", "channel": "p0", "event_id": "e2", "key": "k", "event_ts": 150, "payload": {"amount": 10}},
                {"type": "event", "channel": "p0", "event_id": "e3", "key": "k", "event_ts": 250, "payload": {"amount": 10}},
                {"type": "watermark", "channel": "p0", "ts": 300},
                {"type": "watermark", "channel": "rules", "ts": 300},
            ],
        }
        res = engine.run(workload)
        self.assertTrue(res["ok"])
        summary = [(r["event_id"], r["output_amount"], r["tombstoned"], r["rule_tag"]) for r in res["outputs"]]
        self.assertEqual(summary, [
            ("e0", 10, False, None),
            ("e1", 30, False, "v1"),
            ("e2", 10, True, None),
            ("e3", 50, False, "v3"),
        ])

    def test_05_multi_partition_and_idle_channel_watermarks(self) -> None:
        workload = {
            "config": {"data_partitions": ["p0", "p1"], "rule_channel": "rules"},
            "initial_rules": [{"rule_key": "k", "effective_event_ts": 0, "version_seq": 1, "action": "allow", "tag": "ok"}],
            "stream": [
                {"type": "event", "channel": "p0", "event_id": "e1", "key": "k", "event_ts": 100, "payload": {"amount": 5}},
                {"type": "watermark", "channel": "p0", "ts": 120},
                {"type": "watermark", "channel": "rules", "ts": 120},
                {"type": "watermark", "channel": "p1", "ts": 50},
                {"type": "idle", "channel": "p1", "is_idle": True},
            ],
        }
        res = engine.run(workload)
        self.assertTrue(res["ok"])
        self.assertEqual(res["watermarks"]["effective_watermark"], 120)
        self.assertEqual(res["watermarks"]["idle_channels"], ["p1"])
        self.assertEqual([r["event_id"] for r in res["outputs"]], ["e1"])

    def test_06_late_event_side_output_and_allowed_lateness_boundary(self) -> None:
        workload = {
            "config": {"data_partitions": ["p0"], "rule_channel": "rules", "allowed_lateness": 20},
            "initial_rules": [
                {"rule_key": "k", "effective_event_ts": 0, "version_seq": 1, "action": "scale", "multiplier": 2, "tag": "v1"},
                {"rule_key": "k", "effective_event_ts": 90, "version_seq": 2, "action": "scale", "multiplier": 10, "tag": "v2"},
            ],
            "stream": [
                {"type": "watermark", "channel": "p0", "ts": 100},
                {"type": "watermark", "channel": "rules", "ts": 100},
                {"type": "event", "channel": "p0", "event_id": "e_too_late", "key": "k", "event_ts": 79, "payload": {"amount": 5}},
                {"type": "event", "channel": "p0", "event_id": "e_edge_ok", "key": "k", "event_ts": 80, "payload": {"amount": 5}},
                {"type": "event", "channel": "p0", "event_id": "e_late_ok", "key": "k", "event_ts": 95, "payload": {"amount": 5}},
                {"type": "event", "channel": "p0", "event_id": "e_ontime", "key": "k", "event_ts": 100, "payload": {"amount": 5}},
            ],
        }
        res = engine.run(workload)
        self.assertTrue(res["ok"])
        self.assertEqual([r["event_id"] for r in res["late_side_output"]], ["e_too_late"])
        self.assertEqual(res["late_side_output"][0]["lateness"], 21)
        self.assertEqual(
            [(r["event_id"], r["output_amount"], r["was_allowed_late"], r["rule_tag"]) for r in res["outputs"]],
            [
                ("e_edge_ok", 10, True, "v1"),
                ("e_late_ok", 50, True, "v2"),
                ("e_ontime", 50, False, "v2"),
            ],
        )
        self.assertEqual(res["stats"]["allowed_late_events"], 2)

    def test_07_chandy_lamport_barrier_isolates_post_barrier_rules_and_data(self) -> None:
        workload = {
            "config": {"data_partitions": ["p0"], "rule_channel": "rules"},
            "initial_rules": [
                {"rule_key": "k", "effective_event_ts": 0, "version_seq": 1, "action": "scale", "multiplier": 2, "tag": "v1"}
            ],
            "stream": [
                {"type": "watermark", "channel": "rules", "offset": 1, "ts": 50},
                {"type": "barrier", "channel": "rules", "barrier_id": 1},
                # Post-barrier rule & watermark on already-aligned rules channel:
                {"type": "rule_update", "channel": "rules", "offset": 2, "rule_key": "k", "effective_event_ts": 80, "version_seq": 2, "action": "scale", "multiplier": 10, "tag": "v2"},
                {"type": "watermark", "channel": "rules", "offset": 3, "ts": 150},
                # Pre-barrier event & watermark on p0:
                {"type": "event", "channel": "p0", "offset": 1, "event_id": "e1", "key": "k", "event_ts": 90, "payload": {"amount": 7}},
                {"type": "watermark", "channel": "p0", "offset": 2, "ts": 150},
                {"type": "barrier", "channel": "p0", "barrier_id": 1},
            ],
        }
        res = engine.run(workload)
        self.assertTrue(res["ok"])
        cp = res["checkpoints"][0]
        self.assertEqual(cp["status"], "completed")
        self.assertEqual(cp["effective_watermark"], 50)
        self.assertEqual(cp["channel_watermarks"], {"p0": 150, "rules": 50})
        self.assertEqual(cp["channel_offsets"], {"p0": 2, "rules": 1})
        self.assertEqual(cp["retained_rule_versions"], 1)
        self.assertEqual(cp["buffered_event_ids"], ["e1"])
        self.assertEqual(cp["committed_outputs_count"], 0)
        self.assertEqual(cp["aligned_buffered_records"], 2)
        # After alignment buffer drains, e1 emits using v2!
        self.assertEqual(res["outputs"][0]["output_amount"], 70)
        self.assertEqual(res["outputs"][0]["rule_tag"], "v2")

    def test_08_crash_recover_replay_matches_crash_free_byte_for_byte(self) -> None:
        crash_free = {
            "config": {"data_partitions": ["p0", "p1"], "rule_channel": "rules", "allowed_lateness": 10},
            "initial_rules": [
                {"rule_key": "k", "effective_event_ts": 0, "version_seq": 1, "action": "scale", "multiplier": 2, "tag": "v1"}
            ],
            "stream": [
                {"type": "event", "channel": "p0", "offset": 1, "event_id": "e1", "key": "k", "event_ts": 50, "payload": {"amount": 10}},
                {"type": "watermark", "channel": "p0", "offset": 2, "ts": 60},
                {"type": "watermark", "channel": "p1", "offset": 1, "ts": 60},
                {"type": "watermark", "channel": "rules", "offset": 1, "ts": 60},
                {"type": "rule_update", "channel": "rules", "offset": 2, "rule_key": "k", "effective_event_ts": 100, "version_seq": 2, "action": "scale", "multiplier": 5, "tag": "v2"},
                {"type": "event", "channel": "p1", "offset": 2, "event_id": "e2", "key": "k", "event_ts": 120, "payload": {"amount": 10}},
                {"type": "event", "channel": "p0", "offset": 3, "event_id": "e_late", "key": "k", "event_ts": 10, "payload": {"amount": 3}},
                {"type": "watermark", "channel": "p0", "offset": 4, "ts": 150},
                {"type": "watermark", "channel": "p1", "offset": 3, "ts": 150},
                {"type": "watermark", "channel": "rules", "offset": 3, "ts": 150},
            ],
        }
        with_crash = {
            "config": copy.deepcopy(crash_free["config"]),
            "initial_rules": copy.deepcopy(crash_free["initial_rules"]),
            "stream": [
                {"type": "event", "channel": "p0", "offset": 1, "event_id": "e1", "key": "k", "event_ts": 50, "payload": {"amount": 10}},
                {"type": "watermark", "channel": "p0", "offset": 2, "ts": 60},
                {"type": "watermark", "channel": "p1", "offset": 1, "ts": 60},
                {"type": "watermark", "channel": "rules", "offset": 1, "ts": 60},
                {"type": "barrier", "channel": "p0", "barrier_id": 1},
                {"type": "barrier", "channel": "p1", "barrier_id": 1},
                {"type": "barrier", "channel": "rules", "barrier_id": 1},
                # Post-cp1 work + incomplete barrier 2 before crash:
                {"type": "rule_update", "channel": "rules", "offset": 2, "rule_key": "k", "effective_event_ts": 100, "version_seq": 2, "action": "scale", "multiplier": 5, "tag": "v2"},
                {"type": "event", "channel": "p1", "offset": 2, "event_id": "e2", "key": "k", "event_ts": 120, "payload": {"amount": 10}},
                {"type": "barrier", "channel": "p0", "barrier_id": 2},
                {"type": "crash", "reason": "oom"},
                {"type": "recover"},
                # Replay includes pre-checkpoint duplicate e1 and barrier 1 plus post-checkpoint records:
                {"type": "event", "channel": "p0", "offset": 1, "event_id": "e1", "key": "k", "event_ts": 50, "payload": {"amount": 10}},
                {"type": "barrier", "channel": "p0", "barrier_id": 1},
                {"type": "rule_update", "channel": "rules", "offset": 2, "rule_key": "k", "effective_event_ts": 100, "version_seq": 2, "action": "scale", "multiplier": 5, "tag": "v2"},
                {"type": "event", "channel": "p1", "offset": 2, "event_id": "e2", "key": "k", "event_ts": 120, "payload": {"amount": 10}},
                {"type": "event", "channel": "p0", "offset": 3, "event_id": "e_late", "key": "k", "event_ts": 10, "payload": {"amount": 3}},
                {"type": "watermark", "channel": "p0", "offset": 4, "ts": 150},
                {"type": "watermark", "channel": "p1", "offset": 3, "ts": 150},
                {"type": "watermark", "channel": "rules", "offset": 3, "ts": 150},
            ],
        }
        r_clean = engine.run(crash_free)
        r_crash = engine.run(with_crash)
        self.assertTrue(r_clean["ok"] and r_crash["ok"])
        self.assertEqual(r_crash["outputs"], r_clean["outputs"])
        self.assertEqual(r_crash["late_side_output"], r_clean["late_side_output"])
        self.assertEqual(r_crash["buffered_events"], r_clean["buffered_events"])
        self.assertEqual(r_crash["stats"]["duplicate_events_skipped"], 1)
        self.assertEqual(r_crash["stats"]["aborted_checkpoints"], 1)
        self.assertEqual(r_crash["stats"]["recoveries_count"], 1)

    def test_09_safe_rule_gc_retains_anchor_and_preserves_tombstone(self) -> None:
        workload = {
            "config": {"data_partitions": ["p0"], "rule_channel": "rules", "allowed_lateness": 20, "enable_rule_gc": True},
            "stream": [
                {"type": "rule_update", "rule_key": "k", "effective_event_ts": 10, "version_seq": 1, "action": "scale", "multiplier": 2, "tag": "v1"},
                {"type": "rule_update", "rule_key": "k", "effective_event_ts": 40, "version_seq": 2, "action": "scale", "multiplier": 3, "tag": "v2"},
                {"type": "rule_update", "rule_key": "k", "effective_event_ts": 70, "version_seq": 3, "action": "scale", "multiplier": 4, "tag": "v3"},
                {"type": "rule_update", "rule_key": "k", "effective_event_ts": 90, "version_seq": 4, "tombstone": True},
                {"type": "watermark", "channel": "p0", "ts": 100},
                {"type": "watermark", "channel": "rules", "ts": 100},
                # cutoff = 100 - 20 = 80 -> v1(10), v2(40) pruned; v3(70) anchor kept; v4(90) > 80 kept.
                {"type": "event", "channel": "p0", "event_id": "e_late85", "key": "k", "event_ts": 85, "payload": {"amount": 10}},
                {"type": "event", "channel": "p0", "event_id": "e_tomb95", "key": "k", "event_ts": 95, "payload": {"amount": 10}},
            ],
        }
        res = engine.run(workload)
        self.assertTrue(res["ok"])
        self.assertEqual(res["state"]["pruned_rule_versions"], 2)
        self.assertEqual(res["state"]["retained_rule_versions"], 2)
        self.assertEqual(res["outputs"][0]["output_amount"], 40)
        self.assertTrue(res["outputs"][1]["tombstoned"])

    def test_10_stacked_barriers_complete_in_order(self) -> None:
        workload = {
            "config": {"data_partitions": ["p0", "p1"], "rule_channel": "rules"},
            "initial_rules": [{"rule_key": "k", "effective_event_ts": 0, "version_seq": 1, "action": "allow"}],
            "stream": [
                {"type": "barrier", "channel": "p0", "barrier_id": 1},
                {"type": "event", "channel": "p0", "offset": 1, "event_id": "e_between", "key": "k", "event_ts": 50, "payload": {"amount": 5}},
                {"type": "barrier", "channel": "p0", "barrier_id": 2},
                {"type": "event", "channel": "p0", "offset": 2, "event_id": "e_after2", "key": "k", "event_ts": 60, "payload": {"amount": 6}},
                {"type": "barrier", "channel": "p1", "barrier_id": 1},
                {"type": "barrier", "channel": "rules", "barrier_id": 1},
                {"type": "barrier", "channel": "p1", "barrier_id": 2},
                {"type": "barrier", "channel": "rules", "barrier_id": 2},
                {"type": "watermark", "channel": "p0", "ts": 100},
                {"type": "watermark", "channel": "p1", "ts": 100},
                {"type": "watermark", "channel": "rules", "ts": 100},
            ],
        }
        res = engine.run(workload)
        self.assertTrue(res["ok"])
        self.assertEqual(len(res["checkpoints"]), 2)
        self.assertEqual(res["checkpoints"][0]["buffered_event_ids"], [])
        self.assertEqual(res["checkpoints"][1]["buffered_event_ids"], ["e_between"])
        self.assertEqual([r["event_id"] for r in res["outputs"]], ["e_between", "e_after2"])

    def test_11_superseded_barrier_aborts_cleanly(self) -> None:
        workload = {
            "config": {"data_partitions": ["p0", "p1"], "rule_channel": "rules"},
            "stream": [
                {"type": "barrier", "channel": "p0", "barrier_id": 1},
                {"type": "event", "channel": "p0", "event_id": "e1", "key": "k", "event_ts": 10, "payload": {"amount": 1}},
                # p1 skips barrier 1 and sends barrier 2
                {"type": "barrier", "channel": "p1", "barrier_id": 2},
                {"type": "barrier", "channel": "p0", "barrier_id": 2},
                {"type": "barrier", "channel": "rules", "barrier_id": 2},
            ],
        }
        res = engine.run(workload)
        self.assertTrue(res["ok"])
        self.assertEqual(res["checkpoints"][0]["status"], "aborted")
        self.assertEqual(res["checkpoints"][0]["reason"], "superseded_by_higher_barrier")
        self.assertEqual(res["checkpoints"][1]["status"], "completed")
        self.assertEqual(res["checkpoints"][1]["checkpoint_id"], 2)
        self.assertEqual(res["checkpoints"][1]["buffered_event_ids"], ["e1"])

    def test_12_explicit_abort_checkpoint_drains_buffer(self) -> None:
        workload = {
            "config": {"data_partitions": ["p0"], "rule_channel": "rules"},
            "stream": [
                {"type": "barrier", "channel": "p0", "barrier_id": 1},
                {"type": "event", "channel": "p0", "event_id": "e1", "key": "k", "event_ts": 10, "payload": {"amount": 9}},
                {"type": "watermark", "channel": "p0", "ts": 20},
                {"type": "abort_checkpoint", "barrier_id": 1, "reason": "timeout"},
                {"type": "watermark", "channel": "rules", "ts": 20},
            ],
        }
        res = engine.run(workload)
        self.assertTrue(res["ok"])
        self.assertEqual(res["checkpoints"][0]["status"], "aborted")
        self.assertEqual(res["checkpoints"][0]["reason"], "timeout")
        self.assertEqual([r["event_id"] for r in res["outputs"]], ["e1"])

    def test_13_crash_before_first_checkpoint_restores_initial_rules(self) -> None:
        workload = {
            "config": {"data_partitions": ["p0"], "rule_channel": "rules"},
            "initial_rules": [{"rule_key": "k", "effective_event_ts": 0, "version_seq": 1, "action": "scale", "multiplier": 2, "tag": "init"}],
            "stream": [
                {"type": "rule_update", "rule_key": "k", "effective_event_ts": 10, "version_seq": 2, "action": "scale", "multiplier": 99, "tag": "temp"},
                {"type": "event", "channel": "p0", "event_id": "e1", "key": "k", "event_ts": 20, "payload": {"amount": 5}},
                {"type": "crash"},
                {"type": "recover"},
                {"type": "event", "channel": "p0", "event_id": "e1", "key": "k", "event_ts": 20, "payload": {"amount": 5}},
                {"type": "watermark", "channel": "p0", "ts": 30},
                {"type": "watermark", "channel": "rules", "ts": 30},
            ],
        }
        res = engine.run(workload)
        self.assertTrue(res["ok"])
        self.assertIsNone(res["recoveries"][0]["restored_checkpoint_id"])
        self.assertEqual(res["outputs"][0]["output_amount"], 10)
        self.assertEqual(res["outputs"][0]["rule_tag"], "init")

    def test_14_crash_without_recover_at_eof_preserves_only_committed(self) -> None:
        workload = {
            "config": {"data_partitions": ["p0"], "rule_channel": "rules"},
            "stream": [
                {"type": "event", "channel": "p0", "event_id": "e1", "key": "k", "event_ts": 10, "payload": {"amount": 1}},
                {"type": "watermark", "channel": "p0", "ts": 10},
                {"type": "watermark", "channel": "rules", "ts": 10},
                {"type": "barrier", "channel": "p0", "barrier_id": 1},
                {"type": "barrier", "channel": "rules", "barrier_id": 1},
                {"type": "event", "channel": "p0", "event_id": "e2", "key": "k", "event_ts": 20, "payload": {"amount": 2}},
                {"type": "watermark", "channel": "p0", "ts": 20},
                {"type": "watermark", "channel": "rules", "ts": 20},
                {"type": "crash", "reason": "power_loss"},
            ],
        }
        res = engine.run(workload)
        self.assertTrue(res["ok"])
        self.assertTrue(res["state"]["crashed"])
        self.assertEqual([r["event_id"] for r in res["outputs"]], ["e1"])

    def test_15_gc_pruned_rule_replayed_after_crash_is_deduplicated(self) -> None:
        workload = {
            "config": {"data_partitions": ["p0"], "rule_channel": "rules", "enable_rule_gc": True},
            "stream": [
                {"type": "rule_update", "rule_key": "k", "effective_event_ts": 10, "version_seq": 1, "action": "scale", "multiplier": 2},
                {"type": "rule_update", "rule_key": "k", "effective_event_ts": 50, "version_seq": 2, "action": "scale", "multiplier": 4},
                {"type": "watermark", "channel": "p0", "ts": 100},
                {"type": "watermark", "channel": "rules", "ts": 100},
                {"type": "barrier", "channel": "p0", "barrier_id": 1},
                {"type": "barrier", "channel": "rules", "barrier_id": 1},
                {"type": "crash"},
                {"type": "recover"},
                {"type": "rule_update", "rule_key": "k", "effective_event_ts": 10, "version_seq": 1, "action": "scale", "multiplier": 2},
            ],
        }
        res = engine.run(workload)
        self.assertTrue(res["ok"])
        self.assertEqual(res["stats"]["duplicate_rules_skipped"], 1)
        self.assertEqual(res["stats"]["late_rules_rejected"], 0)
        self.assertEqual(res["state"]["pruned_rule_versions"], 1)

    def test_16_exact_decimal_large_integer_half_up_rounding(self) -> None:
        large_amt = (1 << 53) + 1  # 9007199254740993, loses precision in IEEE-754 float64
        workload = {
            "config": {"data_partitions": ["p0"], "rule_channel": "rules"},
            "initial_rules": [
                {"rule_key": "big", "effective_event_ts": 0, "version_seq": 1, "action": "scale", "multiplier": "1", "bonus": 0},
                {"rule_key": "half", "effective_event_ts": 0, "version_seq": 1, "action": "scale", "multiplier": "1.5", "bonus": 0},
            ],
            "stream": [
                {"type": "event", "channel": "p0", "event_id": "e_big", "key": "big", "event_ts": 1, "payload": {"amount": large_amt}},
                {"type": "event", "channel": "p0", "event_id": "e_pos", "key": "half", "event_ts": 2, "payload": {"amount": 1}},
                {"type": "event", "channel": "p0", "event_id": "e_neg", "key": "half", "event_ts": 3, "payload": {"amount": -1}},
                {"type": "watermark", "channel": "p0", "ts": 10},
                {"type": "watermark", "channel": "rules", "ts": 10},
            ],
        }
        res = engine.run(workload)
        self.assertTrue(res["ok"])
        self.assertEqual(res["outputs"][0]["output_amount"], large_amt)
        self.assertEqual(res["outputs"][1]["output_amount"], 2)
        self.assertEqual(res["outputs"][2]["output_amount"], -2)

    def test_17_structured_error_contracts(self) -> None:
        # Bool rejected for allowed_lateness
        r1 = engine.run({"config": {"allowed_lateness": True}, "stream": []})
        self.assertFalse(r1["ok"])
        self.assertEqual(r1["error"]["code"], "INVALID_CONFIG")

        # Event sent on rule channel
        r2 = engine.run({
            "config": {"data_partitions": ["p0"], "rule_channel": "rules"},
            "stream": [{"type": "event", "channel": "rules", "event_id": "e1", "key": "k", "event_ts": 1, "payload": {"amount": 1}}],
        })
        self.assertFalse(r2["ok"])
        self.assertEqual(r2["error"]["code"], "UNKNOWN_CHANNEL")

        # Non-finite multiplier
        r3 = engine.run({
            "config": {"data_partitions": ["p0"], "rule_channel": "rules"},
            "stream": [{"type": "rule_update", "rule_key": "k", "effective_event_ts": 0, "version_seq": 1, "action": "scale", "multiplier": "NaN"}],
        })
        self.assertFalse(r3["ok"])
        self.assertEqual(r3["error"]["code"], "INVALID_RULE")

        # Invalid barrier_id
        r4 = engine.run({
            "config": {"data_partitions": ["p0"], "rule_channel": "rules"},
            "stream": [{"type": "barrier", "channel": "p0", "barrier_id": 0}],
        })
        self.assertFalse(r4["ok"])
        self.assertEqual(r4["error"]["code"], "INVALID_BARRIER")

        # Operator crashed without recover
        r5 = engine.run({
            "config": {"data_partitions": ["p0"], "rule_channel": "rules"},
            "stream": [
                {"type": "crash"},
                {"type": "event", "channel": "p0", "event_id": "e1", "key": "k", "event_ts": 1, "payload": {"amount": 1}},
            ],
        })
        self.assertFalse(r5["ok"])
        self.assertEqual(r5["error"]["code"], "OPERATOR_CRASHED")

        # Recover when not crashed
        r6 = engine.run({
            "config": {"data_partitions": ["p0"], "rule_channel": "rules"},
            "stream": [{"type": "recover"}],
        })
        self.assertFalse(r6["ok"])
        self.assertEqual(r6["error"]["code"], "INVALID_RECOVERY_STATE")

    def test_18_seeded_gc_and_order_invariance(self) -> None:
        rng = random.Random(22618)
        rules = []
        for idx in range(20):
            rules.append({
                "type": "rule_update",
                "channel": "rules",
                "rule_key": f"k{idx % 3}",
                "effective_event_ts": (idx // 3) * 15,
                "version_seq": idx + 1,
                "action": "scale",
                "multiplier": str(1 + (idx % 4)),
                "tag": f"r{idx}",
            })
        events = []
        for idx in range(40):
            events.append({
                "type": "event",
                "channel": f"p{idx % 2}",
                "event_id": f"e{idx:03d}",
                "key": f"k{idx % 3}",
                "event_ts": rng.randint(0, 120),
                "payload": {"amount": rng.randint(1, 50)},
            })
        stream = list(rules) + list(events)
        rng.shuffle(stream)
        stream.extend([
            {"type": "watermark", "channel": "p0", "ts": 150},
            {"type": "watermark", "channel": "p1", "ts": 150},
            {"type": "watermark", "channel": "rules", "ts": 150},
        ])
        w_gc = {"config": {"data_partitions": ["p0", "p1"], "rule_channel": "rules", "enable_rule_gc": True}, "stream": stream}
        w_nogc = {"config": {"data_partitions": ["p0", "p1"], "rule_channel": "rules", "enable_rule_gc": False}, "stream": stream}
        r_gc = engine.run(w_gc)
        r_nogc = engine.run(w_nogc)
        self.assertTrue(r_gc["ok"] and r_nogc["ok"])
        self.assertEqual(r_gc["outputs"], r_nogc["outputs"])
        self.assertGreater(r_gc["state"]["pruned_rule_versions"], 0)
        self.assertEqual(r_nogc["state"]["pruned_rule_versions"], 0)


if __name__ == "__main__":
    unittest.main()
