#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
BENCH_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
WORKSPACE="${1:-/workspace}"

if [ ! -f "${WORKSPACE}/engine.py" ] && [ -f "${BENCH_ROOT}/solution/engine.py" ]; then
  WORKSPACE="${BENCH_ROOT}/solution"
fi

REPORT_JSON="$(python3 "${BENCH_ROOT}/verify.py" --candidate "${WORKSPACE}" --skip-frozen --json || true)"
printf '%s\n' "${REPORT_JSON}"

if [ -d "/logs/verifier" ]; then
  printf '%s\n' "${REPORT_JSON}" > /logs/verifier/report.json
  python3 -c '
import json, sys
data = json.loads(sys.stdin.read())
passed = (
    data.get("cases_passed") == data.get("cases_total")
    and not data.get("blockers")
    and data.get("base_tests", {}).get("ok", False)
)
with open("/logs/verifier/reward.txt", "w", encoding="utf-8") as fh:
    fh.write("1.0\n" if passed else "0.0\n")
sys.exit(0 if passed else 1)
' <<< "${REPORT_JSON}"
else
  python3 -c '
import json, sys
data = json.loads(sys.stdin.read())
passed = (
    data.get("cases_passed") == data.get("cases_total")
    and not data.get("blockers")
    and data.get("base_tests", {}).get("ok", False)
)
sys.exit(0 if passed else 1)
' <<< "${REPORT_JSON}"
fi
