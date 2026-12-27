# Starter Workspace (`stream-temporal-rules-recovery-22618`)

This workspace contains the baseline multi-partition event-stream processor skeleton (`engine.py`), a sample workload (`sample.json`), and baseline unit tests (`test_base.py`).

## Files

- `engine.py` — Deterministic multi-partition stream processor skeleton exposing `run(workload: dict) -> dict` and CLI `python3 engine.py <input.json>`.
- `sample.json` — Minimal in-order single-version rule workload.
- `test_base.py` — 8 baseline tests covering in-order single-version rules, actions, passthrough, CLI execution, and basic validation.
- `SEED.txt` — Fixed benchmark seed identifier (do not modify).

## Quick Commands

```bash
python3 engine.py sample.json
python3 -m unittest -v test_base.py
```

## Task Summary

Extend `engine.py` (pure Python 3.9+ standard library only) to implement:

1. **Event-Time Versioned Rule-Table Temporal Join** with event buffering until global `effective_watermark >= event_ts`.
2. **Multi-Input Watermark Alignment** (including `idle` channels), **Allowed Lateness**, and **Late-Event Side Output**.
3. **Chandy-Lamport Asynchronous Barrier Alignment & Checkpointing** with strict pre/post-barrier state isolation.
4. **Crash & Exactly-Once Recovery** with checkpoint restoration, incomplete-checkpoint discard, and idempotent deduplication across replayed records.
5. **Safe Rule Version Garbage Collection** retaining the anchor version at or below `effective_watermark - allowed_lateness`.

Do **not** modify `test_base.py`, `sample.json`, or `SEED.txt`. You may add `test.py` and `notes.md`.
