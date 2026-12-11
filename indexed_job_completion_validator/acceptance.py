"""End-to-end acceptance report aggregating canonical, capacity, chaos and SLO."""

from __future__ import annotations

import json
import time
from pathlib import Path
from typing import Any, Dict, List, Optional

from .canonical import run_canonical
from .capacity import run_capacity_stress
from .chaos import run_chaos_campaign
from .models import CheckResult
from .performance import run_slo_benchmark


PROFILES: Dict[str, Dict[str, int]] = {
    "quick": {
        "chaos_seeds": 2,
        "chaos_events": 20,
        "slo_rounds": 2,
        "slo_iterations": 500,
        "real_iterations": 50,
    },
    "standard": {
        "chaos_seeds": 8,
        "chaos_events": 120,
        "slo_rounds": 5,
        "slo_iterations": 2000,
        "real_iterations": 200,
    },
}


def _check(
    checks: List[CheckResult],
    group: str,
    name: str,
    passed: bool,
    detail: str,
    metrics: Optional[Dict[str, Any]] = None,
) -> CheckResult:
    result = CheckResult(group, name, bool(passed), detail, metrics or {})
    checks.append(result)
    return result


def run_acceptance(
    profile: str = "standard",
    output: Optional[str] = None,
    *,
    chaos_seeds: Optional[int] = None,
    chaos_events: Optional[int] = None,
    slo_rounds: Optional[int] = None,
    slo_iterations: Optional[int] = None,
    real_iterations: Optional[int] = None,
) -> Dict[str, Any]:
    if profile not in PROFILES:
        raise ValueError(f"unknown profile {profile!r}; choose {sorted(PROFILES)}")
    settings = dict(PROFILES[profile])
    if chaos_seeds is not None:
        settings["chaos_seeds"] = chaos_seeds
    if chaos_events is not None:
        settings["chaos_events"] = chaos_events
    if slo_rounds is not None:
        settings["slo_rounds"] = slo_rounds
    if slo_iterations is not None:
        settings["slo_iterations"] = slo_iterations
    if real_iterations is not None:
        settings["real_iterations"] = real_iterations

    started = time.perf_counter()
    checks: List[CheckResult] = []

    canonical = run_canonical()
    checks.extend(canonical.checks)
    _check(
        checks,
        "canonical-incident",
        "canonical-scenario-overall",
        canonical.passed,
        f"{len(canonical.checks)} canonical/oracle checks; "
        f"{len(canonical.violations)} violations",
        canonical.metrics,
    )

    capacity = run_capacity_stress()
    checks.extend(capacity.checks)
    _check(
        checks,
        "memory-capacity",
        "capacity-campaign-overall",
        capacity.passed,
        f"{len(capacity.checks)} capacity checks passed",
    )

    chaos = run_chaos_campaign(
        seeds=settings["chaos_seeds"], events=settings["chaos_events"]
    )
    for seed in chaos.seeds:
        _check(
            checks,
            "chaos-campaign",
            f"seed-{seed['seed']}-invariant-convergence",
            seed["passed"],
            f"checks={seed['checkCount']} events={seed['eventCount']} "
            f"maxRecovery={seed['maxRecoveryLatencyMs']}ms "
            f"violations={len(seed['violations'])}",
            seed,
        )
    _check(
        checks,
        "chaos-campaign",
        "chaos-campaign-overall",
        chaos.passed,
        f"seeds={chaos.summary['seeds']} operations={chaos.summary['totalOperations']} "
        f"violations={chaos.summary['violationCount']}",
        chaos.summary,
    )
    _check(
        checks,
        "chaos-campaign",
        "chaos-recovery-within-five-seconds",
        chaos.summary["maxRecoveryLatencyMs"] <= 5000,
        f"maxRecoveryLatency={chaos.summary['maxRecoveryLatencyMs']}ms",
        {"deadlineMs": 5000},
    )

    slo = run_slo_benchmark(
        rounds=settings["slo_rounds"],
        iterations=settings["slo_iterations"],
        real_iterations=settings["real_iterations"],
    )
    _check(
        checks,
        "performance-slo",
        "completion-throughput-at-least-75-percent-baseline",
        slo.medianThroughputRatio >= slo.thresholds["throughputRatioMin"],
        f"median throughput ratio={slo.medianThroughputRatio:.4f} "
        f"(gate >= {slo.thresholds['throughputRatioMin']:.2f})",
        slo.to_dict(),
    )
    _check(
        checks,
        "performance-slo",
        "p99-overhead-within-model-budget",
        slo.medianP99Ratio <= slo.thresholds["p99RatioMax"],
        f"median P99 ratio={slo.medianP99Ratio:.4f} "
        f"(gate <= {slo.thresholds['p99RatioMax']:.2f})",
        slo.to_dict(),
    )
    _check(
        checks,
        "performance-slo",
        "real-coordinator-hotloop-observable",
        slo.realOpsPerSecond > 0 and slo.realWallMs >= 0,
        f"real hot loop {slo.realOpsPerSecond:.1f} ops/s in {slo.realWallMs:.3f}ms",
        {"realOpsPerSecond": slo.realOpsPerSecond, "realWallMs": slo.realWallMs},
    )

    failed_checks = [check for check in checks if not check.passed]
    elapsed_ms = round((time.perf_counter() - started) * 1000.0, 3)
    report = {
        "passed": not failed_checks,
        "profile": profile,
        "generatedAtMs": int(time.time() * 1000),
        "summary": {
            "totalChecks": len(checks),
            "passedChecks": len(checks) - len(failed_checks),
            "failedChecks": len(failed_checks),
            "elapsedMs": elapsed_ms,
            "canonicalPassed": canonical.passed,
            "capacityPassed": capacity.passed,
            "chaosPassed": chaos.passed,
            "sloPassed": slo.passed,
        },
        "groups": [
            "canonical-incident",
            "runtime-invariants",
            "memory-capacity",
            "chaos-campaign",
            "performance-slo",
            "canonical-negative-control",
            "canonical-memory",
        ],
        "checks": [check.to_dict() for check in checks],
        "canonical": canonical.to_dict(),
        "capacity": capacity.to_dict(),
        "chaos": chaos.to_dict(),
        "slo": slo.to_dict(),
    }

    if output is not None:
        path = Path(output)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(
            json.dumps(report, ensure_ascii=False, indent=2, sort_keys=False) + "\n",
            encoding="utf-8",
        )
    return report
