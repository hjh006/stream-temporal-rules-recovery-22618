# Runtime Environment Specification (`stream-temporal-rules-recovery-22618`)

- **Language**: Python 3.9+ (`from __future__ import annotations`, tested on Python 3.9.6+ through 3.12+).
- **Dependencies**: **Zero third-party packages** — Python standard library only (`bisect`, `copy`, `dataclasses`, `decimal`, `fractions`, `hashlib`, `json`, `pathlib`, `random`, `sys`, `unittest`, etc.).
- **Operating Systems**: Cross-platform — works natively on both **macOS** and **Linux** without platform-specific syscalls, shell assumptions, or network access.
- **Interpreter Flags**: Run standard `python3` without `-O` so assertions remain enabled.
- **Offline Verification**: `python3 verify.py --all --skip-frozen` runs 100% offline with zero Docker requirement.
- **Container Image**: `environment/Dockerfile` builds a minimal `python:3.12-slim` image with `/workspace` populated from `starter/`.
