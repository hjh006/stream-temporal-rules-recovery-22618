from __future__ import annotations

import copy
import json
import random
import unittest

import engine


class TestTemporalJoinAndBuffering(unittest.TestCase):
    def test_event_buffering_and_out_of_order_rules(self) -> None:
        workload = {
            "config": {"data_partitions": ["p0", "p1"], "rule_channel": "rules"},
            "stream": [
                {"type": "event", "channel": "p0", "event_id": "e2", "key": "k", "event_ts": 50, "payload": {"amount": 10}},
                {"type": "event", "channel": "p1", "event_id": "e1", "key": "k", "event_ts": 50, "payload": {"amount": 10}},
                {"type": "event", "channel": "p0", "event_id": "e0", "key": "k", "event_ts": 20, "payload": {"amount": 10}},
                {"type": "event", "channel": "p0", "event_id": "e_fut", "key": "k", "event_ts": 200, "payload": {"amount": 10}},
                # Rule updates arrive out of order before watermark reaches 50.
                {"type": "rule_update", "rule_key": "k", "effective_event_ts": 50, "version_seq": 1, "action": "scale", "multiplier": 2, "tag": "v1"},
                {"type": "rule_update", "rule_key": "k", "effective_event_ts": 50, "version_seq": 3, "action": "scale", "multiplier": 5, "tag": "v3"},
                {"type": "rule_update", "rule_key": "k", "effective_event_ts": 50, "version_seq": 2, "action": "scale", "multiplier": 3, "tag": "v2"},
                {"type": "rule_update", "rule_key": "k", "effective_event_ts": 10, "version_seq": 0, "action": "scale", "multiplier": 1, "bonus": 5, "tag": "base"},
                {"type": "watermark", "channel": "p0", "ts": 100},
                {"type": "watermark", "channel": "p1", "ts": 100},
                {"type": "watermark", "channel": "rules", "ts": 100},
            ],
        }
        before = copy.deepcopy(workload)
        res = engine.run(workload)
        self.assertEqual(workload, before)
        self.assertTrue(res["ok"])
        self.assertEqual([o["event_id"] for o in res["outputs"]], ["e0", "e1", "e2"])
        self.assertEqual([o["output_amount"] for o in res["outputs"]], [15, 50, 50])
        self.assertEqual([o["rule_tag"] for o in res["outputs"]], ["base", "v3", "v3"])
        self.assertEqual(
            res["buffered_events"],
            [{"event_id": "e_fut", "channel": "p0", "key": "k", "event_ts": 200, "input_amount": 10}],
        )

    def test_tombstone_and_reactivation(self) -> None:
        workload = {
            "config": {"data_partitions": ["p0"], "rule_channel": "rules", "enable_rule_gc": False},
            "stream": [
                {"type": "rule_update", "rule_key": "k", "effective_event_ts": 10, "version_seq": 1, "action": "scale", "multiplier": 2, "tag": "on1"},
                {
                    "type": "rule_update",
                    "rule_key": "k",
                    "effective_event_ts": 20,
                    "version_seq": 1,
                    "tombstone": True,
                    # Ignored when tombstone is True:
                    "action": "bogus",
                    "multiplier": "NaN",
                    "bonus": "bad",
                    "threshold": False,
                    "tag": "deleted",
                },
                {"type": "rule_update", "rule_key": "k", "effective_event_ts": 20, "version_seq": 2, "action": "alert", "tag": "reborn"},
                {"type": "event", "channel": "p0", "event_id": "e1", "key": "k", "event_ts": 5, "payload": {"amount": 4}},
                {"type": "event", "channel": "p0", "event_id": "e2", "key": "k", "event_ts": 15, "payload": {"amount": 4}},
                {"type": "rule_update", "rule_key": "k", "effective_event_ts": 18, "version_seq": 0, "tombstone": True},
                {"type": "event", "channel": "p0", "event_id": "e3", "key": "k", "event_ts": 19, "payload": {"amount": 4}},
                {"type": "event", "channel": "p0", "event_id": "e4", "key": "k", "event_ts": 20, "payload": {"amount": 4}},
                {"type": "watermark", "channel": "p0", "ts": 25},
                {"type": "watermark", "channel": "rules", "ts": 25},
            ],
        }
        res = engine.run(workload)
        self.assertTrue(res["ok"])
        outs = {o["event_id"]: o for o in res["outputs"]}
        self.assertEqual(outs["e1"]["action"], "passthrough")
        self.assertFalse(outs["e1"]["tombstoned"])
        self.assertEqual(outs["e2"]["output_amount"], 8)
        self.assertFalse(outs["e2"]["tombstoned"])
        self.assertEqual(outs["e3"]["action"], "passthrough")
        self.assertTrue(outs["e3"]["tombstoned"])
        self.assertIsNone(outs["e3"]["rule_effective_ts"])
        self.assertIsNone(outs["e3"]["rule_tag"])
        self.assertEqual(outs["e4"]["action"], "alert")
        self.assertTrue(outs["e4"]["flagged"])
        self.assertEqual(outs["e4"]["rule_tag"], "reborn")

    def test_exact_decimal_round_half_up_and_large_ints(self) -> None:
        huge = 10**30 + 1
        workload = {
            "config": {"data_partitions": ["p0"], "rule_channel": "rules"},
            "initial_rules": [
                {"rule_key": "half", "effective_event_ts": 0, "version_seq": 1, "action": "scale", "multiplier": "1.5"},
                {"rule_key": "neg_bonus", "effective_event_ts": 0, "version_seq": 1, "action": "scale", "multiplier": "-0.5", "bonus": 1},
                {"rule_key": "neg_zero", "effective_event_ts": 0, "version_seq": 1, "action": "scale", "multiplier": "-0.0", "bonus": 3},
                {"rule_key": "sci_pos", "effective_event_ts": 0, "version_seq": 1, "action": "scale", "multiplier": "1e2", "bonus": 7},
                {"rule_key": "sci_tiny", "effective_event_ts": 0, "version_seq": 1, "action": "scale", "multiplier": "1e-5000", "bonus": 5},
                {"rule_key": "f53", "effective_event_ts": 0, "version_seq": 1, "action": "scale", "multiplier": "1.5"},
            ],
            "stream": [
                {"type": "event", "channel": "p0", "event_id": "pos1", "key": "half", "event_ts": 1, "payload": {"amount": 1}},
                {"type": "event", "channel": "p0", "event_id": "neg1", "key": "half", "event_ts": 2, "payload": {"amount": -1}},
                {"type": "event", "channel": "p0", "event_id": "pos2", "key": "half", "event_ts": 3, "payload": {"amount": 3}},
                {"type": "event", "channel": "p0", "event_id": "neg2", "key": "half", "event_ts": 4, "payload": {"amount": -3}},
                {"type": "event", "channel": "p0", "event_id": "zero", "key": "half", "event_ts": 5, "payload": {"amount": 0}},
                {"type": "event", "channel": "p0", "event_id": "nb", "key": "neg_bonus", "event_ts": 6, "payload": {"amount": 1}},
                {"type": "event", "channel": "p0", "event_id": "nz", "key": "neg_zero", "event_ts": 7, "payload": {"amount": 99}},
                {"type": "event", "channel": "p0", "event_id": "sp", "key": "sci_pos", "event_ts": 8, "payload": {"amount": 3}},
                {"type": "event", "channel": "p0", "event_id": "st", "key": "sci_tiny", "event_ts": 9, "payload": {"amount": 10}},
                {"type": "event", "channel": "p0", "event_id": "big53", "key": "f53", "event_ts": 10, "payload": {"amount": (1 << 53) + 1}},
                {"type": "event", "channel": "p0", "event_id": "big30", "key": "half", "event_ts": 11, "payload": {"amount": huge}},
                {"type": "watermark", "channel": "p0", "ts": 20},
                {"type": "watermark", "channel": "rules", "ts": 20},
            ],
        }
        res = engine.run(workload)
        self.assertTrue(res["ok"])
        outs = {o["event_id"]: o["output_amount"] for o in res["outputs"]}
        self.assertEqual(outs["pos1"], 2)
        self.assertEqual(outs["neg1"], -2)
        self.assertEqual(outs["pos2"], 5)
        self.assertEqual(outs["neg2"], -5)
        self.assertEqual(outs["zero"], 0)
        self.assertEqual(outs["nb"], 1)  # -0.5 + 1 = +0.5 -> +1
        self.assertEqual(outs["nz"], 3)
        self.assertEqual(outs["sp"], 307)
        self.assertEqual(outs["st"], 5)
        self.assertEqual(outs["big53"], 13510798882111490)
        self.assertEqual(outs["big30"], (huge * 3 + 1) // 2)

    def test_initial_rules_dedup_and_negative_timestamps(self) -> None:
        workload = {
            "config": {"data_partitions": ["p0"], "rule_channel": "rules"},
            "initial_rules": [
                {"rule_key": "k", "effective_event_ts": -100, "version_seq": 0, "action": "scale", "multiplier": 2, "tag": "first"},
                {"rule_key": "k", "effective_event_ts": -100, "version_seq": 0, "action": "scale", "multiplier": 99, "tag": "dup"},
            ],
            "stream": [
                {"type": "rule_update", "rule_key": "k", "effective_event_ts": -100, "version_seq": 0, "action": "scale", "multiplier": 50},
                {"type": "event", "channel": "p0", "event_id": "e1", "key": "k", "event_ts": -50, "payload": {"amount": 7}},
                {"type": "watermark", "channel": "p0", "ts": -10},
                {"type": "watermark", "channel": "rules", "ts": -10},
                {"type": "watermark", "channel": "p0", "ts": -20},  # regressive negative watermark
            ],
        }
        res = engine.run(workload)
        self.assertTrue(res["ok"])
        self.assertEqual(res["outputs"][0]["output_amount"], 14)
        self.assertEqual(res["outputs"][0]["rule_tag"], "first")
        self.assertEqual(res["stats"]["rule_updates_applied"], 0)
        self.assertEqual(res["stats"]["duplicate_rules_skipped"], 1)
        self.assertEqual(res["watermarks"]["effective_watermark"], -10)
        self.assertEqual(res["watermarks"]["channels"]["p0"], -10)


class TestWatermarksIdleAndLateness(unittest.TestCase):
    def test_idle_channels_and_reactivation(self) -> None:
        workload = {
            "config": {"data_partitions": ["p0", "p1"], "rule_channel": "rules"},
            "stream": [
                {"type": "event", "channel": "p0", "event_id": "e1", "key": "k", "event_ts": 50, "payload": {"amount": 10}},
                {"type": "watermark", "channel": "p0", "ts": 100},
                {"type": "watermark", "channel": "rules", "ts": 100},
                # p1 has None watermark, so global watermark stays None until p1 goes idle.
                {"type": "idle", "channel": "p1"},
                # Now effective_watermark is 100; e1 emitted.
                # Mark all channels idle: watermark stays 100.
                {"type": "idle", "channel": "p0", "is_idle": True},
                {"type": "idle", "channel": "rules", "is_idle": True},
                # Duplicate event e1 on idle p0 reactivates p0 per spec.
                {"type": "event", "channel": "p0", "event_id": "e1", "key": "k", "event_ts": 50, "payload": {"amount": 10}},
                # New event on p1 wakes p1; global watermark stays >= 100.
                {"type": "event", "channel": "p1", "event_id": "e2", "key": "k", "event_ts": 150, "payload": {"amount": 20}},
            ],
        }
        res = engine.run(workload)
        self.assertTrue(res["ok"])
        self.assertEqual(res["watermarks"]["effective_watermark"], 100)
        self.assertEqual(res["watermarks"]["idle_channels"], ["rules"])
        self.assertEqual([o["event_id"] for o in res["outputs"]], ["e1"])
        self.assertEqual([b["event_id"] for b in res["buffered_events"]], ["e2"])
        self.assertEqual(res["stats"]["duplicate_events_skipped"], 1)

    def test_allowed_lateness_late_events_and_late_rules(self) -> None:
        workload = {
            "config": {"data_partitions": ["p0"], "rule_channel": "rules", "allowed_lateness": 10},
            "initial_rules": [
                {"rule_key": "d", "effective_event_ts": 0, "version_seq": 1, "action": "drop", "tag": "drop_all"},
            ],
            "stream": [
                {"type": "watermark", "channel": "p0", "ts": 100},
                {"type": "watermark", "channel": "rules", "ts": 100},
                # Exact watermark ts: not counted as allowed late.
                {"type": "event", "channel": "p0", "event_id": "on_wm", "key": "k", "event_ts": 100, "payload": {"amount": 1}},
                # Allowed late boundary rule (ts = 90 = 100 - 10): accepted!
                {"type": "rule_update", "rule_key": "k", "effective_event_ts": 90, "version_seq": 1, "action": "scale", "multiplier": 3, "tag": "edge"},
                # Too late rule (ts = 89 < 90): rejected!
                {"type": "rule_update", "rule_key": "k", "effective_event_ts": 89, "version_seq": 1, "action": "alert"},
                # Duplicate of rejected late rule: counted as duplicate_rules_skipped, NOT added again!
                {"type": "rule_update", "rule_key": "k", "effective_event_ts": 89, "version_seq": 1, "action": "alert"},
                # Allowed late event on exact boundary (ts = 90).
                {"type": "event", "channel": "p0", "event_id": "late_ok", "key": "k", "event_ts": 90, "payload": {"amount": 5}},
                # Allowed late event matched by drop rule: still increments allowed_late_events!
                {"type": "event", "channel": "p0", "event_id": "late_drop", "key": "d", "event_ts": 95, "payload": {"amount": 5}},
                # Duplicate of dropped event.
                {"type": "event", "channel": "p0", "event_id": "late_drop", "key": "d", "event_ts": 95, "payload": {"amount": 5}},
                # Beyond allowed lateness (ts = 89 < 90).
                {"type": "event", "channel": "p0", "event_id": "too_late", "key": "k", "event_ts": 89, "payload": {"amount": 42}},
                # Duplicate of too_late event.
                {"type": "event", "channel": "p0", "event_id": "too_late", "key": "k", "event_ts": 89, "payload": {"amount": 42}},
            ],
        }
        res = engine.run(workload)
        self.assertTrue(res["ok"])
        outs = {o["event_id"]: o for o in res["outputs"]}
        self.assertFalse(outs["on_wm"]["was_allowed_late"])
        self.assertTrue(outs["late_ok"]["was_allowed_late"])
        self.assertEqual(outs["late_ok"]["output_amount"], 15)
        self.assertEqual(
            res["late_side_output"],
            [
                {
                    "event_id": "too_late",
                    "channel": "p0",
                    "key": "k",
                    "event_ts": 89,
                    "watermark_at_arrival": 100,
                    "allowed_lateness": 10,
                    "lateness": 11,
                    "reason": "beyond_allowed_lateness",
                    "payload": {"amount": 42},
                }
            ],
        )
        self.assertEqual(
            res["late_rule_updates"],
            [
                {
                    "rule_key": "k",
                    "effective_event_ts": 89,
                    "version_seq": 1,
                    "watermark_at_arrival": 100,
                    "allowed_lateness": 10,
                    "reason": "beyond_allowed_lateness",
                }
            ],
        )
        self.assertEqual(res["stats"]["allowed_late_events"], 2)
        self.assertEqual(res["stats"]["dropped_events"], 1)
        self.assertEqual(res["stats"]["late_events"], 1)
        self.assertEqual(res["stats"]["late_rules_rejected"], 1)
        self.assertEqual(res["stats"]["duplicate_events_skipped"], 2)
        self.assertEqual(res["stats"]["duplicate_rules_skipped"], 1)
        self.assertEqual(res["stats"]["processed_events"], 3)


class TestChandyLamportAndRecovery(unittest.TestCase):
    def test_barrier_alignment_fifo_and_cascading_barriers(self) -> None:
        workload = {
            "config": {"data_partitions": ["p0", "p1"], "rule_channel": "rules"},
            "stream": [
                {"type": "event", "channel": "p0", "offset": 0, "event_id": "pre0", "key": "k", "event_ts": 10, "payload": {"amount": 5}},
                {"type": "idle", "channel": "p1", "is_idle": True},
                # Barrier 1 must still wait for idle p1!
                {"type": "barrier", "channel": "p0", "barrier_id": 1},
                {"type": "barrier", "channel": "p0", "barrier_id": 1},  # duplicate active barrier ignored
                # Post-barrier records on aligned p0 are buffered FIFO without mutating state.
                {"type": "event", "channel": "p0", "offset": 1, "event_id": "post1", "key": "k", "event_ts": 20, "payload": {"amount": 10}},
                {"type": "rule_update", "channel": "rules", "offset": 0, "rule_key": "k", "effective_event_ts": 0, "version_seq": 1, "action": "scale", "multiplier": 2},
                {"type": "watermark", "channel": "p0", "offset": 2, "ts": 50},
                # Higher barrier on already-aligned p0 is buffered FIFO behind post1 and wm(50)!
                {"type": "barrier", "channel": "p0", "barrier_id": 2},
                {"type": "event", "channel": "p0", "offset": 3, "event_id": "post2", "key": "k", "event_ts": 30, "payload": {"amount": 7}},
                # Pre-barrier watermark on unaligned rules channel advances wm to 50 (p1 is idle).
                {"type": "watermark", "channel": "rules", "offset": 1, "ts": 50},
                {"type": "barrier", "channel": "rules", "barrier_id": 1},
                # Still waiting for p1 (not yet aligned for barrier 1).
                {"type": "barrier", "channel": "p1", "barrier_id": 1},
                # Complete barrier 2 on p1 and rules.
                {"type": "barrier", "channel": "p1", "barrier_id": 2},
                {"type": "barrier", "channel": "rules", "barrier_id": 2},
                # Stale barrier <= 2 ignored.
                {"type": "barrier", "channel": "p0", "barrier_id": 2},
            ],
        }
        res = engine.run(workload)
        self.assertTrue(res["ok"])
        self.assertEqual(len(res["checkpoints"]), 2)
        cp1, cp2 = res["checkpoints"]
        self.assertEqual(cp1["checkpoint_id"], 1)
        self.assertEqual(cp1["status"], "completed")
        self.assertEqual(cp1["channel_offsets"], {"p0": 0, "p1": None, "rules": 1})
        self.assertEqual(cp1["buffered_events_count"], 1)
        self.assertEqual(cp1["buffered_event_ids"], ["pre0"])
        self.assertEqual(cp1["aligned_buffered_records"], 4)  # post1, wm(50), b2, post2
        self.assertEqual(cp1["sink_tx_id"], "tx-cp-1")

        self.assertEqual(cp2["checkpoint_id"], 2)
        self.assertEqual(cp2["status"], "completed")
        self.assertEqual(cp2["channel_offsets"], {"p0": 2, "p1": None, "rules": 1})
        self.assertEqual(cp2["effective_watermark"], 50)
        self.assertEqual(cp2["committed_outputs_count"], 2)  # pre0 and post1
        self.assertEqual(cp2["aligned_buffered_records"], 1)  # post2
        self.assertEqual(cp2["sink_tx_id"], "tx-cp-2")
        self.assertEqual([o["event_id"] for o in res["outputs"]], ["pre0", "post1"])
        self.assertEqual([o["output_amount"] for o in res["outputs"]], [10, 20])
        # post2 (event_ts=30) drained after cp2 completed when effective_watermark=50 and allowed_lateness=0.
        self.assertEqual([e["event_id"] for e in res["late_side_output"]], ["post2"])
        self.assertEqual(res["late_side_output"][0]["lateness"], 20)
        self.assertIsNone(res["state"]["in_flight_barrier"])

    def test_idle_then_event_full_prefix_replay_exact(self) -> None:
        cfg = {"data_partitions": ["p0", "p1"], "rule_channel": "rules", "allowed_lateness": 0}
        prefix = [
            {"type": "idle", "channel": "p0", "is_idle": True},
            {"type": "event", "channel": "p0", "event_id": "e1", "key": "k", "event_ts": 10, "payload": {"amount": 5}},
        ]
        suffix = [
            {"type": "watermark", "channel": "p1", "ts": 100},
            {"type": "watermark", "channel": "rules", "ts": 100},
            {"type": "event", "channel": "p0", "event_id": "e2", "key": "k", "event_ts": 20, "payload": {"amount": 6}},
            {"type": "watermark", "channel": "p0", "ts": 100},
        ]
        clean = engine.run({"config": cfg, "stream": prefix + suffix})
        replayed = engine.run(
            {
                "config": cfg,
                "stream": prefix
                + [
                    {"type": "barrier", "channel": "p0", "barrier_id": 1},
                    {"type": "barrier", "channel": "p1", "barrier_id": 1},
                    {"type": "barrier", "channel": "rules", "barrier_id": 1},
                    {"type": "crash", "reason": "oom"},
                    {"type": "recover"},
                ]
                + prefix
                + suffix,
            }
        )
        self.assertTrue(replayed["ok"])
        self.assertEqual(replayed["outputs"], clean["outputs"])
        self.assertEqual(replayed["late_side_output"], clean["late_side_output"])
        self.assertEqual(replayed["buffered_events"], clean["buffered_events"])
        self.assertEqual(replayed["watermarks"], clean["watermarks"])

    def test_superseded_barrier_and_explicit_abort(self) -> None:
        workload = {
            "config": {"data_partitions": ["p0", "p1"], "rule_channel": "rules"},
            "stream": [
                {"type": "barrier", "channel": "p0", "barrier_id": 1},
                {"type": "event", "channel": "p0", "event_id": "e1", "key": "k", "event_ts": 10, "payload": {"amount": 1}},
                # Superseded by higher barrier on unaligned p1.
                {"type": "barrier", "channel": "p1", "barrier_id": 3},
                # Lower than active barrier 3 -> ignored.
                {"type": "barrier", "channel": "rules", "barrier_id": 2},
                # Non-matching abort -> ignored.
                {"type": "abort_checkpoint", "barrier_id": 9, "reason": "wrong_id"},
                # Event on aligned p1 is buffered.
                {"type": "event", "channel": "p1", "event_id": "e2", "key": "k", "event_ts": 20, "payload": {"amount": 2}},
                # Explicit abort matching 3 drains e2.
                {"type": "abort_checkpoint", "barrier_id": 3, "reason": "timeout"},
                # Leave barrier 4 in flight at EOF.
                {"type": "barrier", "channel": "rules", "barrier_id": 4},
                {"type": "event", "channel": "rules", "event_id": "e3", "key": "k", "event_ts": 30, "payload": {"amount": 3}}
                if False
                else {"type": "watermark", "channel": "rules", "ts": 100},
            ],
        }
        res = engine.run(workload)
        self.assertTrue(res["ok"])
        self.assertEqual(len(res["checkpoints"]), 2)
        self.assertEqual(res["checkpoints"][0]["reason"], "superseded_by_higher_barrier")
        self.assertEqual(res["checkpoints"][0]["aligned_channels"], ["p0"])
        self.assertEqual(res["checkpoints"][0]["missing_channels"], ["p1", "rules"])
        self.assertEqual(res["checkpoints"][1]["reason"], "timeout")
        self.assertEqual(res["checkpoints"][1]["aligned_channels"], ["p1"])
        self.assertEqual(res["checkpoints"][1]["missing_channels"], ["p0", "rules"])
        self.assertEqual(
            res["state"]["in_flight_barrier"],
            {
                "barrier_id": 4,
                "aligned_channels": ["rules"],
                "missing_channels": ["p0", "p1"],
                "buffered_records": 1,
            },
        )
        self.assertEqual([b["event_id"] for b in res["buffered_events"]], ["e1", "e2"])

    def test_crash_before_first_checkpoint_and_unrecovered_eof(self) -> None:
        workload = {
            "config": {"data_partitions": ["p0"], "rule_channel": "rules"},
            "initial_rules": [{"rule_key": "k", "effective_event_ts": 0, "version_seq": 1, "action": "scale", "multiplier": 2}],
            "stream": [
                {"type": "event", "channel": "p0", "event_id": "e1", "key": "k", "event_ts": 10, "payload": {"amount": 5}},
                {"type": "watermark", "channel": "p0", "ts": 20},
                {"type": "watermark", "channel": "rules", "ts": 20},
                {"type": "barrier", "channel": "p0", "barrier_id": 1},
                {"type": "crash", "reason": "power_loss"},
            ],
        }
        res = engine.run(workload)
        self.assertTrue(res["ok"])
        self.assertTrue(res["state"]["crashed"])
        self.assertIsNone(res["state"]["in_flight_barrier"])
        self.assertEqual(res["outputs"], [])
        self.assertEqual(res["state"]["retained_rule_versions"], 1)
        self.assertIsNone(res["watermarks"]["effective_watermark"])
        self.assertEqual(res["stats"]["aborted_checkpoints"], 1)
        self.assertEqual(res["checkpoints"][0]["reason"], "crash_before_alignment")

        # Now recover and verify restored_checkpoint_id is None and initial rule intact.
        workload2 = copy.deepcopy(workload)
        workload2["stream"].extend(
            [
                {"type": "recover"},
                {"type": "event", "channel": "p0", "event_id": "e1", "key": "k", "event_ts": 10, "payload": {"amount": 5}},
                {"type": "watermark", "channel": "p0", "ts": 20},
                {"type": "watermark", "channel": "rules", "ts": 20},
            ]
        )
        res2 = engine.run(workload2)
        self.assertTrue(res2["ok"])
        self.assertFalse(res2["state"]["crashed"])
        self.assertIsNone(res2["recoveries"][0]["restored_checkpoint_id"])
        self.assertEqual(res2["recoveries"][0]["reason"], "power_loss")
        self.assertEqual(res2["outputs"][0]["output_amount"], 10)
        self.assertEqual(res2["stats"]["duplicate_events_skipped"], 0)

    def test_crash_replay_byte_identical_with_gc_pruned_and_late_rules(self) -> None:
        prefix = [
            {"type": "rule_update", "offset": 0, "rule_key": "k", "effective_event_ts": 10, "version_seq": 1, "action": "scale", "multiplier": 2, "tag": "v1"},
            {"type": "rule_update", "offset": 1, "rule_key": "k", "effective_event_ts": 20, "version_seq": 1, "action": "scale", "multiplier": 3, "tag": "v2"},
            {"type": "rule_update", "offset": 2, "rule_key": "d", "effective_event_ts": 0, "version_seq": 1, "action": "drop"},
            {"type": "event", "channel": "p0", "offset": 0, "event_id": "e1", "key": "k", "event_ts": 15, "payload": {"amount": 5}},
            {"type": "event", "channel": "p0", "offset": 1, "event_id": "ed", "key": "d", "event_ts": 25, "payload": {"amount": 5}},
            {"type": "event", "channel": "p1", "offset": 0, "event_id": "ebuf", "key": "k", "event_ts": 150, "payload": {"amount": 4}},
            {"type": "watermark", "channel": "p0", "offset": 2, "ts": 100},
            {"type": "watermark", "channel": "p1", "offset": 1, "ts": 100},
            {"type": "watermark", "channel": "rules", "offset": 3, "ts": 100},
            {"type": "event", "channel": "p0", "offset": 3, "event_id": "elate", "key": "k", "event_ts": 50, "payload": {"amount": 9}},
            {"type": "rule_update", "offset": 4, "rule_key": "k", "effective_event_ts": 40, "version_seq": 1, "action": "alert"},
        ]
        suffix = [
            {"type": "event", "channel": "p0", "offset": 4, "event_id": "e2", "key": "k", "event_ts": 160, "payload": {"amount": 6}},
            {"type": "event", "channel": "p1", "offset": 2, "event_id": "e3", "key": "k", "event_ts": 250, "payload": {"amount": 7}},
            {"type": "watermark", "channel": "p0", "offset": 5, "ts": 200},
            {"type": "watermark", "channel": "p1", "offset": 3, "ts": 200},
            {"type": "watermark", "channel": "rules", "offset": 5, "ts": 200},
        ]
        cfg = {"data_partitions": ["p0", "p1"], "rule_channel": "rules", "allowed_lateness": 10, "enable_rule_gc": True}
        clean = engine.run({"config": cfg, "stream": prefix + suffix})
        crashed_stream = (
            prefix
            + [
                {"type": "barrier", "channel": "p0", "barrier_id": 1},
                {"type": "barrier", "channel": "p1", "barrier_id": 1},
                {"type": "barrier", "channel": "rules", "barrier_id": 1},
                # Uncommitted work + in-flight barrier 2 discarded on crash.
                {"type": "event", "channel": "p0", "offset": 4, "event_id": "e2", "key": "k", "event_ts": 160, "payload": {"amount": 6}},
                {"type": "barrier", "channel": "p0", "barrier_id": 2},
                {"type": "crash", "reason": "worker_oom"},
                {"type": "recover"},
                # Replay full prefix (including GC-pruned v1, dropped ed, late elate, late rule, regressive wms, stale barrier 1).
            ]
            + prefix
            + [{"type": "barrier", "channel": "p0", "barrier_id": 1}]
            + suffix
        )
        recovered = engine.run({"config": cfg, "stream": crashed_stream})
        self.assertTrue(recovered["ok"])
        for field in ("outputs", "late_side_output", "late_rule_updates", "buffered_events"):
            self.assertEqual(
                json.dumps(recovered[field], sort_keys=True),
                json.dumps(clean[field], sort_keys=True),
            )
        self.assertEqual(recovered["state"]["pruned_rule_versions"], clean["state"]["pruned_rule_versions"])
        self.assertEqual(recovered["stats"]["rule_updates_applied"], clean["stats"]["rule_updates_applied"])
        self.assertEqual(recovered["stats"]["duplicate_rules_skipped"], 4)  # v1(GC-pruned), v2, d, late(40)
        self.assertEqual(recovered["stats"]["duplicate_events_skipped"], 4)  # e1, ed, ebuf, elate
        self.assertEqual(recovered["stats"]["completed_checkpoints"], 1)
        self.assertEqual(recovered["stats"]["aborted_checkpoints"], 1)
        self.assertEqual(recovered["stats"]["recoveries_count"], 1)

    def test_double_crash_reuses_same_snapshot_cleanly(self) -> None:
        workload = {
            "config": {"data_partitions": ["p0"], "rule_channel": "rules"},
            "stream": [
                {"type": "event", "channel": "p0", "event_id": "e1", "key": "k", "event_ts": 10, "payload": {"amount": 1}},
                {"type": "watermark", "channel": "p0", "ts": 10},
                {"type": "watermark", "channel": "rules", "ts": 10},
                {"type": "barrier", "channel": "p0", "barrier_id": 1},
                {"type": "barrier", "channel": "rules", "barrier_id": 1},
                {"type": "event", "channel": "p0", "event_id": "tmp1", "key": "k", "event_ts": 20, "payload": {"amount": 2}},
                {"type": "crash", "reason": "c1"},
                {"type": "recover"},
                {"type": "event", "channel": "p0", "event_id": "tmp2", "key": "k", "event_ts": 30, "payload": {"amount": 3}},
                {"type": "crash", "reason": "c2"},
                {"type": "recover"},
                {"type": "event", "channel": "p0", "event_id": "tmp2", "key": "k", "event_ts": 30, "payload": {"amount": 3}},
            ],
        }
        res = engine.run(workload)
        self.assertTrue(res["ok"])
        self.assertEqual(res["stats"]["recoveries_count"], 2)
        self.assertEqual(res["stats"]["duplicate_events_skipped"], 0)
        self.assertEqual([b["event_id"] for b in res["buffered_events"]], ["tmp2"])


class TestRuleGCAndInvariants(unittest.TestCase):
    def test_gc_retains_tombstone_anchor_and_runs_on_rule_update(self) -> None:
        workload = {
            "config": {"data_partitions": ["p0"], "rule_channel": "rules", "allowed_lateness": 10, "enable_rule_gc": True},
            "stream": [
                {"type": "rule_update", "rule_key": "k", "effective_event_ts": 10, "version_seq": 1, "action": "scale", "multiplier": 2},
                {"type": "rule_update", "rule_key": "k", "effective_event_ts": 50, "version_seq": 1, "tombstone": True},
                {"type": "watermark", "channel": "p0", "ts": 100},
                {"type": "watermark", "channel": "rules", "ts": 100},
                # Now cutoff=90; (10,1) pruned, tombstone (50,1) retained as anchor.
                # New rule at cutoff=90 with seq=2 triggers GC, pruning tombstone (50,1).
                {"type": "rule_update", "rule_key": "k", "effective_event_ts": 90, "version_seq": 2, "action": "allow", "tag": "new_anchor"},
                # Lower seq=1 at cutoff=90 is inserted then immediately pruned by GC keeping seq=2.
                {"type": "rule_update", "rule_key": "k", "effective_event_ts": 90, "version_seq": 1, "action": "alert"},
                {"type": "event", "channel": "p0", "event_id": "e1", "key": "k", "event_ts": 95, "payload": {"amount": 5}},
            ],
        }
        res = engine.run(workload)
        self.assertTrue(res["ok"])
        self.assertEqual(res["state"]["retained_rule_versions"], 1)
        self.assertEqual(res["state"]["pruned_rule_versions"], 3)
        self.assertEqual(res["outputs"][0]["rule_tag"], "new_anchor")
        self.assertEqual(res["outputs"][0]["action"], "allow")

    def test_randomized_gc_equivalence_and_crash_replay_determinism(self) -> None:
        rng = random.Random(22618)
        for trial in range(10):
            parts = ["p0", "p1", "p2"]
            keys = ["a", "b", "c"]
            base_stream = []
            wm_state = {ch: 0 for ch in parts + ["rules"]}
            evt_counter = 0
            for i in range(60):
                choice = rng.random()
                if choice < 0.25:
                    ch = "rules"
                    eff_ts = max(0, wm_state["rules"] + rng.randint(-15, 25))
                    tomb = rng.random() < 0.2
                    action = rng.choice(["allow", "scale", "alert", "drop"])
                    base_stream.append(
                        {
                            "type": "rule_update",
                            "channel": ch,
                            "offset": i,
                            "rule_key": rng.choice(keys),
                            "effective_event_ts": eff_ts,
                            "version_seq": rng.randint(0, 3),
                            "tombstone": tomb,
                            "action": action,
                            "multiplier": rng.choice(["1.5", "-0.5", 2, 0.25]),
                            "bonus": rng.randint(-5, 5),
                            "threshold": rng.choice([None, 10, 50]),
                            "tag": f"t{trial}_{i}",
                        }
                    )
                elif choice < 0.7:
                    evt_counter += 1
                    ch = rng.choice(parts)
                    ts = max(0, wm_state[ch] + rng.randint(-20, 30))
                    base_stream.append(
                        {
                            "type": "event",
                            "channel": ch,
                            "offset": i,
                            "event_id": f"e_{trial}_{evt_counter}",
                            "key": rng.choice(keys),
                            "event_ts": ts,
                            "payload": {"amount": rng.randint(-20, 60)},
                        }
                    )
                elif choice < 0.9:
                    ch = rng.choice(parts + ["rules"])
                    wm_state[ch] += rng.randint(0, 20)
                    base_stream.append({"type": "watermark", "channel": ch, "offset": i, "ts": wm_state[ch]})
                else:
                    ch = rng.choice(parts + ["rules"])
                    base_stream.append({"type": "idle", "channel": ch, "offset": i, "is_idle": rng.random() < 0.5})

            split = 30
            cfg_gc = {"data_partitions": parts, "rule_channel": "rules", "allowed_lateness": 10, "enable_rule_gc": True}
            cfg_nogc = {"data_partitions": parts, "rule_channel": "rules", "allowed_lateness": 10, "enable_rule_gc": False}

            res_gc = engine.run({"config": cfg_gc, "stream": base_stream})
            res_nogc = engine.run({"config": cfg_nogc, "stream": base_stream})
            self.assertTrue(res_gc["ok"])
            self.assertTrue(res_nogc["ok"])
            self.assertEqual(res_gc["outputs"], res_nogc["outputs"])
            self.assertEqual(res_gc["late_side_output"], res_nogc["late_side_output"])
            self.assertEqual(res_gc["late_rule_updates"], res_nogc["late_rule_updates"])
            self.assertEqual(res_gc["buffered_events"], res_nogc["buffered_events"])

            snap_at_split = engine.run({"config": cfg_gc, "stream": base_stream[:split]})
            idle_at_split = set(snap_at_split["watermarks"]["idle_channels"])
            replay_prefix = [
                s
                for s in base_stream[:split]
                if s["type"] != "idle" and s.get("channel") not in idle_at_split
            ]
            crash_stream = (
                base_stream[:split]
                + [
                    {"type": "barrier", "channel": "p0", "barrier_id": 1},
                    {"type": "barrier", "channel": "p1", "barrier_id": 1},
                    {"type": "barrier", "channel": "p2", "barrier_id": 1},
                    {"type": "barrier", "channel": "rules", "barrier_id": 1},
                ]
                + base_stream[split : split + 10]
                + [{"type": "crash", "reason": "fuzz_crash"}, {"type": "recover"}]
                + replay_prefix
                + [{"type": "barrier", "channel": "p0", "barrier_id": 1}]
                + base_stream[split:]
            )
            res_rec = engine.run({"config": cfg_gc, "stream": crash_stream})
            self.assertTrue(res_rec["ok"])
            self.assertEqual(
                json.dumps(res_rec["outputs"], sort_keys=True),
                json.dumps(res_gc["outputs"], sort_keys=True),
            )
            self.assertEqual(
                json.dumps(res_rec["late_side_output"], sort_keys=True),
                json.dumps(res_gc["late_side_output"], sort_keys=True),
            )
            self.assertEqual(
                json.dumps(res_rec["late_rule_updates"], sort_keys=True),
                json.dumps(res_gc["late_rule_updates"], sort_keys=True),
            )
            self.assertEqual(
                json.dumps(res_rec["buffered_events"], sort_keys=True),
                json.dumps(res_gc["buffered_events"], sort_keys=True),
            )

    def test_randomized_full_prefix_replay_no_idle(self) -> None:
        rng = random.Random(226180)
        for trial in range(10):
            parts = ["p0", "p1", "p2"]
            keys = ["a", "b", "c"]
            base_stream = []
            wm_state = {ch: 0 for ch in parts + ["rules"]}
            evt_counter = 0
            for i in range(60):
                choice = rng.random()
                if choice < 0.25:
                    eff_ts = max(0, wm_state["rules"] + rng.randint(-15, 25))
                    base_stream.append(
                        {
                            "type": "rule_update",
                            "channel": "rules",
                            "offset": i,
                            "rule_key": rng.choice(keys),
                            "effective_event_ts": eff_ts,
                            "version_seq": rng.randint(0, 3),
                            "tombstone": rng.random() < 0.2,
                            "action": rng.choice(["allow", "scale", "alert", "drop"]),
                            "multiplier": rng.choice(["1.5", "-0.5", 2, 0.25]),
                            "bonus": rng.randint(-5, 5),
                            "threshold": rng.choice([None, 10, 50]),
                            "tag": f"t{trial}_{i}",
                        }
                    )
                elif choice < 0.75:
                    evt_counter += 1
                    ch = rng.choice(parts)
                    ts = max(0, wm_state[ch] + rng.randint(-20, 30))
                    base_stream.append(
                        {
                            "type": "event",
                            "channel": ch,
                            "offset": i,
                            "event_id": f"f_{trial}_{evt_counter}",
                            "key": rng.choice(keys),
                            "event_ts": ts,
                            "payload": {"amount": rng.randint(-20, 60)},
                        }
                    )
                else:
                    ch = rng.choice(parts + ["rules"])
                    wm_state[ch] += rng.randint(0, 20)
                    base_stream.append({"type": "watermark", "channel": ch, "offset": i, "ts": wm_state[ch]})

            cfg = {"data_partitions": parts, "rule_channel": "rules", "allowed_lateness": 10, "enable_rule_gc": True}
            clean = engine.run({"config": cfg, "stream": base_stream})
            split = 30
            crash_stream = (
                base_stream[:split]
                + [{"type": "barrier", "channel": ch, "barrier_id": 1} for ch in parts + ["rules"]]
                + base_stream[split : split + 10]
                + [{"type": "crash", "reason": "fuzz_full"}, {"type": "recover"}]
                + base_stream
            )
            rec = engine.run({"config": cfg, "stream": crash_stream})
            self.assertTrue(rec["ok"])
            for field in ("outputs", "late_side_output", "late_rule_updates", "buffered_events"):
                self.assertEqual(
                    json.dumps(rec[field], sort_keys=True),
                    json.dumps(clean[field], sort_keys=True),
                )


class TestValidationErrors(unittest.TestCase):
    def test_structured_error_codes(self) -> None:
        cases = [
            (None, "INVALID_CONFIG", None),
            ({"config": {"data_partitions": []}, "stream": []}, "INVALID_CONFIG", None),
            ({"config": {"data_partitions": ["p0", "p0"]}, "stream": []}, "INVALID_CONFIG", None),
            ({"config": {"data_partitions": ["p0"], "rule_channel": "p0"}, "stream": []}, "INVALID_CONFIG", None),
            ({"config": {"allowed_lateness": True}, "stream": []}, "INVALID_CONFIG", None),
            ({"config": {"enable_rule_gc": "yes"}, "stream": []}, "INVALID_CONFIG", None),
            ({"initial_rules": {}, "stream": []}, "INVALID_CONFIG", None),
            ({"initial_rules": [{"rule_key": "k", "effective_event_ts": 0, "version_seq": -1}], "stream": []}, "INVALID_RULE", None),
            ({"stream": "bad"}, "INVALID_CONFIG", None),
            ({"stream": [{"type": "bogus"}]}, "INVALID_STEP", 0),
            ({"stream": [{"type": "event", "channel": "rules", "event_id": "e", "key": "k", "event_ts": 1, "payload": {"amount": 1}}]}, "UNKNOWN_CHANNEL", 0),
            ({"stream": [{"type": "rule_update", "channel": "p0", "rule_key": "k", "effective_event_ts": 0, "version_seq": 0}]}, "UNKNOWN_CHANNEL", 0),
            ({"stream": [{"type": "rule_update", "rule_key": "k", "effective_event_ts": 0, "version_seq": 0, "action": "scale", "multiplier": float("nan")}]}, "INVALID_RULE", 0),
            ({"stream": [{"type": "rule_update", "rule_key": "k", "effective_event_ts": 0, "version_seq": 0, "action": "scale", "multiplier": "sNaN"}]}, "INVALID_RULE", 0),
            ({"stream": [{"type": "rule_update", "rule_key": "k", "effective_event_ts": 0, "version_seq": 0, "action": "scale", "multiplier": True}]}, "INVALID_RULE", 0),
            ({"stream": [{"type": "rule_update", "rule_key": "k", "effective_event_ts": True, "version_seq": 0}]}, "INVALID_RULE", 0),
            ({"stream": [{"type": "event", "channel": "p0", "offset": -1, "event_id": "e", "key": "k", "event_ts": 1, "payload": {"amount": 1}}]}, "INVALID_STEP", 0),
            ({"stream": [{"type": "event", "channel": "p0", "offset": True, "event_id": "e", "key": "k", "event_ts": 1, "payload": {"amount": 1}}]}, "INVALID_STEP", 0),
            ({"stream": [{"type": "event", "channel": "p0", "event_id": "e", "key": "k", "event_ts": 1, "payload": {"amount": 1.0}}]}, "INVALID_STEP", 0),
            ({"stream": [{"type": "idle", "channel": "p0", "is_idle": 1}]}, "INVALID_STEP", 0),
            ({"stream": [{"type": "barrier", "channel": "p0", "barrier_id": 0}]}, "INVALID_BARRIER", 0),
            ({"stream": [{"type": "barrier", "channel": "p0", "barrier_id": True}]}, "INVALID_BARRIER", 0),
            ({"stream": [{"type": "abort_checkpoint", "barrier_id": 0}]}, "INVALID_BARRIER", 0),
            ({"stream": [{"type": "abort_checkpoint", "barrier_id": 1, "reason": " "}]}, "INVALID_STEP", 0),
            ({"stream": [{"type": "crash", "reason": ""}]}, "INVALID_STEP", 0),
            ({"stream": [{"type": "recover"}]}, "INVALID_RECOVERY_STATE", 0),
            ({"stream": [{"type": "crash"}, {"type": "watermark", "channel": "p0", "ts": 1}]}, "OPERATOR_CRASHED", 1),
            ({"stream": [{"type": "crash"}, {"type": "crash"}]}, "OPERATOR_CRASHED", 1),
            # Error on aligned channel is validated immediately on arrival, not deferred.
            (
                {
                    "config": {"data_partitions": ["p0", "p1"], "rule_channel": "rules"},
                    "stream": [
                        {"type": "barrier", "channel": "p0", "barrier_id": 1},
                        {"type": "event", "channel": "p0", "offset": -5, "event_id": "e", "key": "k", "event_ts": 1, "payload": {"amount": 1}},
                    ],
                },
                "INVALID_STEP",
                1,
            ),
        ]
        for workload, expected_code, expected_step in cases:
            with self.subTest(expected_code=expected_code, workload=workload):
                res = engine.run(workload)
                self.assertFalse(res["ok"])
                self.assertEqual(res["error"]["code"], expected_code)
                self.assertEqual(res["error"]["step_index"], expected_step)


if __name__ == "__main__":
    unittest.main()
