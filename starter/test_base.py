from __future__ import annotations

import copy
import json
from pathlib import Path
import subprocess
import sys
import unittest

import engine


class TestBaseStreamEngine(unittest.TestCase):
    """8 baseline in-order single-version rule tests that must always pass."""

    def test_01_sample_json_cli_and_api_match(self) -> None:
        sample_path = Path(__file__).resolve().parent / "sample.json"
        raw = sample_path.read_text(encoding="utf-8")
        workload = json.loads(raw)
        before = copy.deepcopy(workload)

        api_out = engine.run(workload)
        self.assertEqual(workload, before, "run() must not mutate input workload")
        self.assertTrue(api_out["ok"])
        self.assertEqual(len(api_out["outputs"]), 3)
        self.assertEqual(api_out["outputs"][0]["output_amount"], 160)
        self.assertTrue(api_out["outputs"][0]["flagged"])
        self.assertEqual(api_out["outputs"][1]["action"], "alert")
        self.assertTrue(api_out["outputs"][1]["flagged"])
        self.assertEqual(api_out["outputs"][2]["action"], "passthrough")

        proc = subprocess.run(
            [sys.executable, str(Path(__file__).resolve().parent / "engine.py"), str(sample_path)],
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.assertEqual(json.loads(proc.stdout), api_out)

    def test_02_single_partition_allow_rule(self) -> None:
        workload = {
            "config": {"data_partitions": ["p0"], "rule_channel": "rules"},
            "initial_rules": [
                {
                    "rule_key": "k1",
                    "effective_event_ts": 0,
                    "version_seq": 1,
                    "action": "allow",
                    "threshold": 50,
                    "tag": "base_allow",
                }
            ],
            "stream": [
                {"type": "event", "channel": "p0", "event_id": "e1", "key": "k1", "event_ts": 10, "payload": {"amount": 40}},
                {"type": "event", "channel": "p0", "event_id": "e2", "key": "k1", "event_ts": 20, "payload": {"amount": 60}},
                {"type": "watermark", "channel": "p0", "ts": 20},
                {"type": "watermark", "channel": "rules", "ts": 20},
            ],
        }
        res = engine.run(workload)
        self.assertTrue(res["ok"])
        self.assertEqual([r["event_id"] for r in res["outputs"]], ["e1", "e2"])
        self.assertFalse(res["outputs"][0]["flagged"])
        self.assertTrue(res["outputs"][1]["flagged"])
        self.assertEqual(res["watermarks"]["effective_watermark"], 20)

    def test_03_scale_rule_with_multiplier_and_bonus(self) -> None:
        workload = {
            "config": {"data_partitions": ["p0"], "rule_channel": "rules"},
            "initial_rules": [
                {
                    "rule_key": "usd",
                    "effective_event_ts": 0,
                    "version_seq": 1,
                    "action": "scale",
                    "multiplier": "1.25",
                    "bonus": 5,
                    "threshold": 130,
                    "tag": "fx_v1",
                }
            ],
            "stream": [
                {"type": "event", "channel": "p0", "event_id": "e1", "key": "usd", "event_ts": 10, "payload": {"amount": 100}},
                {"type": "watermark", "channel": "p0", "ts": 10},
                {"type": "watermark", "channel": "rules", "ts": 10},
            ],
        }
        res = engine.run(workload)
        self.assertTrue(res["ok"])
        out = res["outputs"][0]
        self.assertEqual(out["output_amount"], 130)
        self.assertTrue(out["flagged"])
        self.assertEqual(out["rule_tag"], "fx_v1")

    def test_04_alert_rule_without_and_with_threshold(self) -> None:
        workload = {
            "config": {"data_partitions": ["p0"], "rule_channel": "rules"},
            "initial_rules": [
                {"rule_key": "always", "effective_event_ts": 0, "version_seq": 1, "action": "alert", "tag": "a1"},
                {"rule_key": "gated", "effective_event_ts": 0, "version_seq": 1, "action": "alert", "threshold": 100, "tag": "a2"},
            ],
            "stream": [
                {"type": "event", "channel": "p0", "event_id": "e1", "key": "always", "event_ts": 1, "payload": {"amount": 1}},
                {"type": "event", "channel": "p0", "event_id": "e2", "key": "gated", "event_ts": 2, "payload": {"amount": 99}},
                {"type": "event", "channel": "p0", "event_id": "e3", "key": "gated", "event_ts": 3, "payload": {"amount": 100}},
                {"type": "watermark", "channel": "p0", "ts": 10},
                {"type": "watermark", "channel": "rules", "ts": 10},
            ],
        }
        res = engine.run(workload)
        self.assertTrue(res["ok"])
        self.assertEqual([r["flagged"] for r in res["outputs"]], [True, False, True])

    def test_05_drop_rule_filters_matching_events(self) -> None:
        workload = {
            "config": {"data_partitions": ["p0"], "rule_channel": "rules"},
            "initial_rules": [
                {"rule_key": "spam", "effective_event_ts": 0, "version_seq": 1, "action": "drop", "tag": "block_all"},
                {"rule_key": "cap", "effective_event_ts": 0, "version_seq": 1, "action": "drop", "threshold": 50, "tag": "cap_50"},
            ],
            "stream": [
                {"type": "event", "channel": "p0", "event_id": "e1", "key": "spam", "event_ts": 1, "payload": {"amount": 5}},
                {"type": "event", "channel": "p0", "event_id": "e2", "key": "cap", "event_ts": 2, "payload": {"amount": 49}},
                {"type": "event", "channel": "p0", "event_id": "e3", "key": "cap", "event_ts": 3, "payload": {"amount": 50}},
                {"type": "watermark", "channel": "p0", "ts": 10},
                {"type": "watermark", "channel": "rules", "ts": 10},
            ],
        }
        res = engine.run(workload)
        self.assertTrue(res["ok"])
        self.assertEqual([r["event_id"] for r in res["outputs"]], ["e2"])
        self.assertEqual(res["outputs"][0]["action"], "allow")
        self.assertEqual(res["stats"]["dropped_events"], 2)
        self.assertEqual(res["stats"]["processed_events"], 3)

    def test_06_in_stream_rule_update_before_events(self) -> None:
        workload = {
            "config": {"data_partitions": ["p0"], "rule_channel": "rules"},
            "stream": [
                {
                    "type": "rule_update",
                    "channel": "rules",
                    "rule_key": "k1",
                    "effective_event_ts": 10,
                    "version_seq": 1,
                    "action": "scale",
                    "multiplier": 3,
                    "tag": "triple",
                },
                {"type": "event", "channel": "p0", "event_id": "e1", "key": "k1", "event_ts": 20, "payload": {"amount": 7}},
                {"type": "watermark", "channel": "p0", "ts": 25},
                {"type": "watermark", "channel": "rules", "ts": 25},
            ],
        }
        res = engine.run(workload)
        self.assertTrue(res["ok"])
        self.assertEqual(res["outputs"][0]["output_amount"], 21)
        self.assertEqual(res["stats"]["rule_updates_applied"], 1)

    def test_07_empty_stream_returns_clean_state(self) -> None:
        workload = {
            "config": {"data_partitions": ["p0", "p1"], "rule_channel": "rules"},
            "initial_rules": [
                {"rule_key": "k1", "effective_event_ts": 0, "version_seq": 1, "action": "allow"}
            ],
            "stream": [],
        }
        res = engine.run(workload)
        self.assertTrue(res["ok"])
        self.assertEqual(res["outputs"], [])
        self.assertEqual(res["late_side_output"], [])
        self.assertEqual(res["buffered_events"], [])
        self.assertEqual(res["state"]["retained_rule_versions"], 1)
        self.assertIsNone(res["watermarks"]["effective_watermark"])

    def test_08_invalid_channel_returns_structured_error(self) -> None:
        workload = {
            "config": {"data_partitions": ["p0"], "rule_channel": "rules"},
            "stream": [
                {"type": "event", "channel": "p9", "event_id": "e1", "key": "k1", "event_ts": 1, "payload": {"amount": 1}}
            ],
        }
        res = engine.run(workload)
        self.assertFalse(res["ok"])
        self.assertEqual(res["error"]["code"], "UNKNOWN_CHANNEL")
        self.assertEqual(res["error"]["step_index"], 0)


if __name__ == "__main__":
    unittest.main()
