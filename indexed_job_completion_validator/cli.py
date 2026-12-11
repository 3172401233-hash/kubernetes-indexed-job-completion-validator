"""Command-line interface for the Indexed Job completion validator."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import List, Optional

from .acceptance import PROFILES, run_acceptance
from .capacity import run_capacity_stress
from .canonical import run_canonical
from .chaos import run_chaos_campaign
from .performance import run_slo_benchmark


def _write_json(path: Optional[str], payload: dict) -> None:
    if not path:
        return
    output = Path(path)
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )


def _print_canonical_summary(run) -> None:
    metrics = run.metrics
    print(f"canonical passed={run.passed} checks={len(run.checks)} violations={len(run.violations)}")
    print(
        "primary confirmed="
        f"{metrics['primaryConfirmed']}/8, unaffected="
        f"{metrics['unaffectedConfirmed']}/3, cancel={metrics['cancelPhase']}"
    )
    print(
        "external backend writes="
        f"{metrics['backendExternalWrites']}, dedup hits={metrics['effectDedupHits']}, "
        f"late fenced={metrics['lateResultsFenced']}, duplicate claims rejected="
        f"{metrics['duplicateClaimsRejected']}, max recovery="
        f"{metrics['maxRecoveryLatencyMs']}ms"
    )
    print(
        "naive negative control reproduced="
        f"{run.naive['reproduced']} duplicate writes="
        f"{run.naive['duplicateWriteCount']} finalizer stuck="
        f"{run.naive['finalizerStuck']}"
    )
    for violation in run.violations:
        print(f"VIOLATION: {violation}")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m indexed_job_completion_validator",
        description="Deterministic Indexed Job completion safety validator.",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    demo = subparsers.add_parser("demo", help="Run the canonical incident scenario.")
    demo.add_argument("--output", help="Optional JSON report path.")

    acceptance = subparsers.add_parser("acceptance", help="Run all acceptance gates.")
    acceptance.add_argument("--profile", choices=sorted(PROFILES), default="standard")
    acceptance.add_argument(
        "--output",
        default="artifacts/indexed-job-completion-report.json",
        help="JSON report output path.",
    )
    acceptance.add_argument("--strict", action="store_true", help="Exit nonzero on failure.")

    chaos = subparsers.add_parser("chaos", help="Run seeded chaos campaigns.")
    chaos.add_argument("--seeds", type=int, default=8)
    chaos.add_argument("--events", type=int, default=120)
    chaos.add_argument("--output", default="artifacts/chaos-report.json")

    capacity = subparsers.add_parser("capacity", help="Run memory cap stress.")
    capacity.add_argument("--json", action="store_true", help="Emit JSON summary.")
    capacity.add_argument("--output", default="artifacts/capacity-report.json")

    benchmark = subparsers.add_parser("benchmark", help="Run throughput SLO benchmark.")
    benchmark.add_argument("--rounds", type=int, default=5)
    benchmark.add_argument("--iterations", type=int, default=2000)
    benchmark.add_argument("--real-iterations", type=int, default=200)
    benchmark.add_argument("--output", default="artifacts/slo-report.json")

    return parser


def main(argv: Optional[List[str]] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.command == "demo":
        run = run_canonical()
        _print_canonical_summary(run)
        _write_json(args.output, run.to_dict())
        return 0 if run.passed else 1

    if args.command == "acceptance":
        report = run_acceptance(profile=args.profile, output=args.output)
        summary = report["summary"]
        print(
            f"acceptance {summary['passedChecks']}/{summary['totalChecks']} checks passed "
            f"in {summary['elapsedMs']}ms; passed={report['passed']}"
        )
        slo = report["slo"]
        print(
            "SLO throughput_ratio="
            f"{slo['medianThroughputRatio']:.4f} gate>="
            f"{slo['thresholds']['throughputRatioMin']}; "
            f"real_hotloop={slo['realOpsPerSecond']:.1f} ops/s"
        )
        chaos_summary = report["chaos"]["summary"]
        print(
            f"chaos seeds={chaos_summary['seeds']} operations="
            f"{chaos_summary['totalOperations']} violations="
            f"{chaos_summary['violationCount']} max_recovery="
            f"{chaos_summary['maxRecoveryLatencyMs']}ms"
        )
        if args.output:
            print(f"report written to {args.output}")
        return 0 if report["passed"] or not args.strict else 1

    if args.command == "chaos":
        report = run_chaos_campaign(seeds=args.seeds, events=args.events)
        _write_json(args.output, report.to_dict())
        print(json.dumps(report.summary, ensure_ascii=False, indent=2))
        if args.output:
            print(f"report written to {args.output}")
        return 0 if report.passed else 1

    if args.command == "capacity":
        result = run_capacity_stress()
        payload = result.to_dict()
        _write_json(args.output, payload)
        if args.json or not args.output:
            print(json.dumps({"passed": result.passed, "checks": payload["checks"]}, ensure_ascii=False, indent=2))
        else:
            print(f"capacity passed={result.passed} checks={len(result.checks)}; report={args.output}")
        return 0 if result.passed else 1

    if args.command == "benchmark":
        result = run_slo_benchmark(
            rounds=args.rounds,
            iterations=args.iterations,
            real_iterations=args.real_iterations,
        )
        payload = result.to_dict()
        _write_json(args.output, payload)
        print(
            f"throughput_ratio={result.medianThroughputRatio:.4f} "
            f"p99_ratio={result.medianP99Ratio:.4f} "
            f"real={result.realOpsPerSecond:.1f} ops/s passed={result.passed}"
        )
        if args.output:
            print(f"report written to {args.output}")
        return 0 if result.passed else 1

    parser.error(f"unsupported command {args.command!r}")
    return 2


if __name__ == "__main__":
    sys.exit(main())
