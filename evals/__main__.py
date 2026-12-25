"""python -m evals [case ...] [--list] [--verbose] [--json FILE]"""
from __future__ import annotations

import argparse
import asyncio
import json
import logging
import sys
from dataclasses import asdict

from .runner import Result, load_cases, run_all


def _tally(result: Result, kind: str) -> str:
    checks = [c for c in result.checks if c.kind == kind]
    return f"{sum(c.ok for c in checks)}/{len(checks)}"


def report(results: list[Result], verbose: bool = False) -> None:
    width = max(len(r.case) for r in results)
    print(f"{'case':<{width}}  result  outcome  path   agent calls  model calls  seconds")
    for r in results:
        if r.skipped:
            print(f"{r.case:<{width}}  SKIP    {r.skipped}")
            continue
        steps = (len(r.seen.path), sum(r.seen.model_calls.values())) if r.seen else ("-", "-")
        print(f"{r.case:<{width}}  {'pass' if r.ok else 'FAIL':<6}  {_tally(r, 'outcome'):<7}  "
              f"{_tally(r, 'path'):<5}  {steps[0]:<11}  {steps[1]:<11}  {r.seconds}")
        for c in r.checks:
            if not c.ok:
                print(f"    {c.kind}: {c.name}: {c.detail}")
        if r.error:
            print(f"    error: {r.error}")
        if verbose and r.seen:
            print(f"    path: {' > '.join(r.seen.path)}")
            for n, reply in enumerate(r.seen.replies, 1):
                print(f"    reply {n}: " + reply.replace("\n", "\n      "))
    ran = [r for r in results if not r.skipped]
    print(f"\n{sum(r.ok for r in ran)} of {len(ran)} cases passed"
          + (f", {len(results) - len(ran)} skipped" if len(ran) < len(results) else ""))


def main() -> int:
    p = argparse.ArgumentParser(prog="python -m evals", description="Offline evals: no API key needed.")
    p.add_argument("cases", nargs="*", help="names of cases (default: all)")
    p.add_argument("--list", action="store_true", help="list the cases and stop")
    p.add_argument("--verbose", action="store_true", help="show the path and every reply")
    p.add_argument("--json", metavar="FILE", help="also write the full results to a file")
    args = p.parse_args()
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")
    try:
        cases = load_cases(args.cases)
    except ValueError as e:
        p.error(str(e))
    if args.list:
        for name, case in cases.items():
            print(f"{name}: {case['description']}")
        return 0
    logging.disable(logging.ERROR)      # failures that a case causes on purpose
    results = asyncio.run(run_all(cases))
    report(results, args.verbose)
    if args.json:
        with open(args.json, "w", encoding="utf-8") as f:
            json.dump([{**asdict(r), "ok": r.ok} for r in results], f, indent=2, ensure_ascii=False)
    ran = [r for r in results if not r.skipped]
    return 0 if ran and all(r.ok for r in ran) else 1


if __name__ == "__main__":
    sys.exit(main())
