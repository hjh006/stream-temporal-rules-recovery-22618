# `stream-temporal-rules-recovery-22618` (ClawHunt B6 · Order #22618)

**Event-Time Streaming Engine: Versioned Rule-Table Temporal Join, Out-of-Order Watermark Alignment, Late-Event Side Output, and Chandy-Lamport Asynchronous Barrier Checkpoint Exactly-Once Crash Recovery**
（流处理引擎 · Feature Implementation · 专家 · 按事件时间切换版本规则表与检查点精确一次恢复功能实现）

## Quick Start (100% Offline, No Docker Required)

```bash
# Run full benchmark self-verification (starter, solution, mutant, static checks, answer.patch)
python3 verify.py --all --skip-frozen

# List all 42 hidden deterministic test cases
python3 verify.py --list

# Evaluate a specific candidate workspace directory (enforces B0–B4 scope checks)
python3 verify.py --candidate /path/to/workspace --skip-frozen

# Run a single hidden test case against solution or a candidate
python3 verify.py --case core_11_chandy_lamport_barrier_alignment_rule_isolation --skip-frozen

# Emit machine-readable JSON verification report
python3 verify.py --all --skip-frozen --json
```

## Repository Layout

| Path | Description |
|---|---|
| `task.md`, `instruction.md` | Complete, byte-for-byte identical task specification & exact I/O/error contract |
| `task.toml`, `environment/Dockerfile` | Harbor-compatible task metadata & `python:3.12-slim` environment |
| `ENVIRONMENT.md`, `RUBRIC.md`, `BLOCKING.md`, `SOURCES.md` | Runtime spec, 60+40 rubric, B0–B4 blockers, provenance & MIT + unrestricted AI grant |
| `starter/` | Baseline multi-partition stream processor skeleton (`engine.py`), `sample.json`, `SEED.txt`, `test_base.py` (8/8 passing) |
| `solution/` | Reference implementation (`engine.py`), 18 regression tests (`test.py`), `notes.md`, exact `answer.patch`, `solve.sh`, `review.json` |
| `tests/` | 100% independent offline `Fraction`-based batch temporal-join oracle (`oracle.py`), 42 deterministic cases (`cases.py`: 16 core / 20 edge / 6 legacy), 1-hunk mutation (`mutation.json`), `weights.json`, `runner.py`, Harbor `test.sh` |
| `verify.py` | Self-contained offline verifier CLI (`--all`, `--case`, `--list`, `--candidate`, `--skip-frozen`, `--json`) |
