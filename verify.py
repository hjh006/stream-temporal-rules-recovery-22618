#!/usr/bin/env python3
from __future__ import annotations

"""Offline verifier for ClawHunt B6 benchmark stream-temporal-rules-recovery-22618."""

import argparse
import ast
import json
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
from typing import Any, Dict, List, Optional, Set, Tuple

ROOT = Path(__file__).resolve().parent
TESTS_DIR = ROOT / "tests"
if str(TESTS_DIR) not in sys.path:
    sys.path.insert(0, str(TESTS_DIR))

from cases import build_cases  # noqa: E402
from runner import (  # noqa: E402
    SOLUTION_DIR,
    STARTER_DIR,
    _is_stdlib_module,
    check_frozen_manifest,
    evaluate_candidate,
    evaluate_mutant,
    load_weights,
)


REQUIRED_FILES = [
    "README.md",
    "task.md",
    "instruction.md",
    "task.toml",
    "ENVIRONMENT.md",
    "RUBRIC.md",
    "BLOCKING.md",
    "SOURCES.md",
    "environment/Dockerfile",
    "starter/README.md",
    "starter/SEED.txt",
    "starter/sample.json",
    "starter/engine.py",
    "starter/test_base.py",
    "solution/engine.py",
    "solution/test.py",
    "solution/notes.md",
    "solution/answer.patch",
    "solution/solve.sh",
    "solution/review.json",
    "tests/oracle.py",
    "tests/cases.py",
    "tests/mutation.json",
    "tests/runner.py",
    "tests/weights.json",
    "tests/test.sh",
    "verify.py",
]


def _collect_top_imports(py_path: Path) -> Set[str]:
    tree = ast.parse(py_path.read_text(encoding="utf-8"), filename=str(py_path))
    mods: Set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                mods.add(alias.name.split(".")[0])
        elif isinstance(node, ast.ImportFrom):
            if node.level == 0 and node.module:
                mods.add(node.module.split(".")[0])
    return mods


def check_repo_integrity() -> Tuple[bool, List[str]]:
    errors: List[str] = []
    if sys.version_info < (3, 9):
        errors.append(f"B0: Python >= 3.9 required, got {sys.version}")
    if not __debug__:
        errors.append("B0: Python must not be invoked with -O")

    for rel in REQUIRED_FILES:
        if not (ROOT / rel).is_file():
            errors.append(f"Missing required benchmark file: {rel}")

    if errors:
        return False, errors

    # task.md and instruction.md must be byte-for-byte identical
    if (ROOT / "task.md").read_bytes() != (ROOT / "instruction.md").read_bytes():
        errors.append("instruction.md is not byte-for-byte identical to task.md")

    # Zero third-party imports across all benchmark Python modules
    local_allowed = {"engine", "cases", "oracle", "runner"}
    py_files = [
        ROOT / "starter" / "engine.py",
        ROOT / "starter" / "test_base.py",
        ROOT / "solution" / "engine.py",
        ROOT / "solution" / "test.py",
        ROOT / "tests" / "oracle.py",
        ROOT / "tests" / "cases.py",
        ROOT / "tests" / "runner.py",
        ROOT / "verify.py",
    ]
    for pf in py_files:
        for mod in sorted(_collect_top_imports(pf)):
            if not _is_stdlib_module(mod, local_allowed):
                errors.append(f"Non-stdlib import '{mod}' detected in {pf.relative_to(ROOT)}")

    # Oracle independence check
    oracle_imports = _collect_top_imports(ROOT / "tests" / "oracle.py")
    forbidden_oracle = oracle_imports & {"engine", "starter", "solution"}
    if forbidden_oracle:
        errors.append(f"tests/oracle.py must not import engine/starter/solution: {sorted(forbidden_oracle)}")

    # answer.patch exact byte-for-byte verification
    patch_path = SOLUTION_DIR / "answer.patch"
    if patch_path.stat().st_size == 0:
        errors.append("solution/answer.patch is empty")
    else:
        patch_bin = shutil.which("patch")
        if patch_bin is not None:
            with tempfile.TemporaryDirectory(prefix="verify_patch_") as td:
                tmp_engine = Path(td) / "engine.py"
                shutil.copy2(STARTER_DIR / "engine.py", tmp_engine)
                proc = subprocess.run(
                    [patch_bin, "-u", str(tmp_engine), str(patch_path)],
                    capture_output=True,
                    text=True,
                    check=False,
                )
                if proc.returncode != 0:
                    errors.append(f"solution/answer.patch failed to apply: {proc.stdout} {proc.stderr}")
                elif tmp_engine.read_bytes() != (SOLUTION_DIR / "engine.py").read_bytes():
                    errors.append("Patched starter/engine.py does not match solution/engine.py byte-for-byte")

    return (len(errors) == 0), errors


def _print_case_list() -> int:
    weights = load_weights()["case_weights"]
    cases = build_cases()
    print(f"Total cases: {len(cases)}")
    for idx, c in enumerate(cases, start=1):
        print(f"{idx:2d}. [{c.group:6s}] ({weights[c.case_id]:4.2f} pts) {c.case_id} — {c.title}")
    return 0


def _print_report(report: Dict[str, Any]) -> None:
    label = report["label"]
    passed = report["cases_passed"]
    total = report["cases_total"]
    score = report["automated_score"]
    max_score = report["max_automated_score"]
    base_ok = report.get("base_tests", {}).get("ok", False)
    cand_t = report.get("candidate_tests", {})
    cli_ok = report.get("cli_smoke", {}).get("ok", False)

    cand_status = "N/A" if not cand_t.get("present") else ("PASS" if cand_t.get("ok") else "FAIL")
    print(f"=== {label.upper()} ({report['candidate_dir']}) ===")
    print(
        f"  base_tests={'PASS' if base_ok else 'FAIL'} | "
        f"cand_tests={cand_status} | "
        f"cli_smoke={'PASS' if cli_ok else 'FAIL'} | "
        f"determinism={'PASS' if report.get('determinism_ok') else 'FAIL'} | "
        f"immutability={'PASS' if report.get('immutability_ok') else 'FAIL'}"
    )
    groups = report.get("groups", {})
    if groups:
        g_parts = [
            f"{g}: {groups[g]['passed']}/{groups[g]['total']} ({groups[g]['score']:.2f}/{groups[g]['max_score']:.2f})"
            for g in ("core", "edge", "legacy")
            if g in groups
        ]
        print("  groups: " + " | ".join(g_parts))
    print(f"  hidden_cases: {passed}/{total} | automated_score: {score:.2f}/{max_score:.2f}")

    if "mutation_caught" in report:
        status = "CAUGHT" if report["mutation_caught"] else "ESCAPED"
        print(f"  mutant ({report['mutation_name']}): {status} | failed={report['failed_case_ids']}")

    failed_cases = [c for c in report.get("cases", []) if not c["passed"]]
    if failed_cases:
        print(f"  failed_cases ({len(failed_cases)}):")
        for fc in failed_cases[:10]:
            print(f"    - [{fc['group']}] {fc['case_id']}: {fc['first_diff']}")
        if len(failed_cases) > 10:
            print(f"    ... and {len(failed_cases) - 10} more")

    blockers = report.get("blockers", [])
    if blockers:
        print(f"  blockers ({len(blockers)}): " + "; ".join(blockers))
    else:
        print("  blockers: 0")


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(
        description="Verify stream-temporal-rules-recovery-22618 benchmark targets."
    )
    parser.add_argument("--all", action="store_true", help="Run starter, solution, mutant (and trial if present)")
    parser.add_argument("--candidate", type=str, default=None, help="Evaluate a candidate workspace directory")
    parser.add_argument("--case", type=str, default=None, help="Run only a single case_id")
    parser.add_argument("--list", action="store_true", help="List all hidden test cases and exit")
    parser.add_argument("--skip-frozen", action="store_true", help="Skip tests/frozen.json checksum validation")
    parser.add_argument("--json", action="store_true", help="Emit JSON output")
    args = parser.parse_args(argv)

    if args.list:
        return _print_case_list()

    if not args.skip_frozen:
        frozen_ok, frozen_errs = check_frozen_manifest()
        if not frozen_ok:
            if args.json:
                print(json.dumps({"ok": False, "frozen_errors": frozen_errs}, indent=2))
            else:
                print("FROZEN MANIFEST CHECK FAILED:")
                for err in frozen_errs:
                    print(f"  - {err}")
            return 1

    if args.candidate is not None:
        cand_dir = Path(args.candidate).resolve()
        report = evaluate_candidate("candidate", cand_dir, case_filter=args.case, check_scope=True)
        if args.json:
            print(json.dumps(report, indent=2))
        else:
            _print_report(report)
        return 0 if not report["blockers"] else 1

    if args.all or args.case is not None:
        static_ok, static_errs = check_repo_integrity()
        if not static_ok:
            if args.json:
                print(json.dumps({"ok": False, "static_errors": static_errs}, indent=2))
            else:
                print("STATIC REPO INTEGRITY CHECK FAILED:")
                for err in static_errs:
                    print(f"  - {err}")
            return 1

        targets = ["starter", "solution", "mutant"]
        trial_dir = ROOT / "trial"
        if (trial_dir / "engine.py").is_file():
            targets.append("trial")

        reports: Dict[str, Any] = {}
        overall_ok = True
        for t in targets:
            if t == "starter":
                rep = evaluate_candidate("starter", STARTER_DIR, case_filter=args.case, check_scope=False)
                if not rep.get("base_tests", {}).get("ok") or not rep.get("cli_smoke", {}).get("ok"):
                    overall_ok = False
                if args.case is None and rep["cases_passed"] == rep["cases_total"]:
                    overall_ok = False
            elif t == "solution":
                rep = evaluate_candidate("solution", SOLUTION_DIR, case_filter=args.case, check_scope=False)
                if rep["blockers"] or rep["cases_passed"] != rep["cases_total"]:
                    overall_ok = False
            elif t == "mutant":
                rep = evaluate_mutant(case_filter=args.case)
                if args.case is None and (not rep.get("base_tests", {}).get("ok") or not rep.get("mutation_caught")):
                    overall_ok = False
            elif t == "trial":
                # Diagnostic blind-model trial: record its score & blockers faithfully
                # without failing overall benchmark integrity (starter/solution/mutant).
                rep = evaluate_candidate("trial", trial_dir, case_filter=args.case, check_scope=False)
                if not rep.get("base_tests", {}).get("ok") or not rep.get("cli_smoke", {}).get("ok"):
                    overall_ok = False
            reports[t] = rep

        if args.json:
            print(json.dumps({"ok": overall_ok, "static_integrity": "OK", "reports": reports}, indent=2))
        else:
            print(f"Static integrity & answer.patch: OK (Python {sys.version.split()[0]}, {sys.platform})")
            print()
            for t in targets:
                _print_report(reports[t])
                print()
            print(f"OVERALL VERIFICATION: {'PASS' if overall_ok else 'FAIL'}")
        return 0 if overall_ok else 1

    parser.print_help()
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
