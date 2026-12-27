#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
TARGET_DIR="${1:-/workspace}"

mkdir -p "${TARGET_DIR}"

if [ -f "${TARGET_DIR}/engine.py" ] && [ -f "${SCRIPT_DIR}/answer.patch" ] && command -v patch >/dev/null 2>&1; then
  if patch --dry-run -u "${TARGET_DIR}/engine.py" "${SCRIPT_DIR}/answer.patch" >/dev/null 2>&1; then
    patch -u "${TARGET_DIR}/engine.py" "${SCRIPT_DIR}/answer.patch"
    if [ -f "${SCRIPT_DIR}/test.py" ]; then
      cp "${SCRIPT_DIR}/test.py" "${TARGET_DIR}/test.py"
    fi
    if [ -f "${SCRIPT_DIR}/notes.md" ]; then
      cp "${SCRIPT_DIR}/notes.md" "${TARGET_DIR}/notes.md"
    fi
    exit 0
  fi
fi

cp "${SCRIPT_DIR}/engine.py" "${TARGET_DIR}/engine.py"
if [ -f "${SCRIPT_DIR}/test.py" ]; then
  cp "${SCRIPT_DIR}/test.py" "${TARGET_DIR}/test.py"
fi
if [ -f "${SCRIPT_DIR}/notes.md" ]; then
  cp "${SCRIPT_DIR}/notes.md" "${TARGET_DIR}/notes.md"
fi
