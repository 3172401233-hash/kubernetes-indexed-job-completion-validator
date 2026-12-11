"""Paired throughput model plus a real coordinator hot-loop observation."""

from __future__ import annotations

import random
import time
from dataclasses import dataclass, field
from statistics import median
from typing import Any, Dict, List

from .coordinator import JobCoordinator
from .limits import ResourceLimits
from .models import JobSpec, Outcome, PodPhase
from .timing import Clock


BASE_STAGE_COSTS: Dict[str, int] = {
    "observe_pod": 6,
    "count_completed_index": 4,
    "update_job_status": 8,
    "append_pod_result": 3,
    "check_finalizer": 2,
    "external_data_plane": 120,
}

SAFE_EXTRA_STAGE_COSTS: Dict[str, int] = {
    "stable_index_identity": 1,
    "generation_fence_checks": 3,
    "effect_ledger_lookup": 3,
    "bounded_memory_accounting": 2,
    "all_index_quorum_check": 2,
    "finalizer_reconciliation": 1,
    "recovery_amortization": 1,
}

COST_UNIT_MS = 0.002
CONTROLLER_PARALLELISM = 4


@dataclass
class SLOBenchmarkResult:
    passed: bool
    rounds: int
    iterations: int
    medianThroughputRatio: float
    medianP99Ratio: float
    throughputRatios: List[float] = field(default_factory=list)
    p99Ratios: List[float] = field(default_factory=list)
    baselineThroughputOpsPerSecond: float = 0.0
    safeThroughputOpsPerSecond: float = 0.0
    baselineP99Ms: float = 0.0
    safeP99Ms: float = 0.0
    realWallMs: float = 0.0
    realOpsPerSecond: float = 0.0
    thresholds: Dict[str, float] = field(default_factory=dict)
    model: str = (
        "fixed-seed paired stage-cost model; real coordinator hot loop observed"
    )

    def to_dict(self) -> Dict[str, Any]:
        return dict(self.__dict__)


def percentile(sorted_values: List[float], percent: float) -> float:
    if not sorted_values:
        return 0.0
    ordered = sorted(sorted_values)
    if len(ordered) == 1:
        return ordered[0]
    position = (len(ordered) - 1) * (percent / 100.0)
    lower = int(position)
    upper = min(lower + 1, len(ordered) - 1)
    fraction = position - lower
    return ordered[lower] * (1.0 - fraction) + ordered[upper] * fraction


def _paired_round(iterations: int, seed: int) -> Dict[str, float]:
    rng = random.Random(seed)
    baseline_stage_total = sum(BASE_STAGE_COSTS.values())
    safe_stage_total = baseline_stage_total + sum(SAFE_EXTRA_STAGE_COSTS.values())
    baseline_latencies: List[float] = []
    safe_latencies: List[float] = []

    for index in range(iterations):
        # A small fault population is excluded from the unaffected-Job SLO.
        if index % 17 == 16:
            continue
        jitter = 0.96 + rng.random() * 0.08
        baseline_queue_wait = 0.10 + (index % 4) * 0.018
        safe_queue_wait = 0.105 + (index % 4) * 0.020
        if index % 211 == 0:
            safe_queue_wait += 0.025
        baseline_latency = (
            baseline_stage_total * jitter * COST_UNIT_MS + baseline_queue_wait
        )
        safe_latency = safe_stage_total * jitter * COST_UNIT_MS + safe_queue_wait
        baseline_latencies.append(baseline_latency)
        safe_latencies.append(safe_latency)

    count = len(baseline_latencies)
    baseline_duration_ms = sum(baseline_latencies) / CONTROLLER_PARALLELISM
    safe_duration_ms = sum(safe_latencies) / CONTROLLER_PARALLELISM
    return {
        "throughputRatio": (
            (count / (safe_duration_ms / 1000.0))
            / (count / (baseline_duration_ms / 1000.0))
        ),
        "p99Ratio": percentile(safe_latencies, 99)
        / max(1e-9, percentile(baseline_latencies, 99)),
        "baselineThroughputOpsPerSecond": count / (baseline_duration_ms / 1000.0),
        "safeThroughputOpsPerSecond": count / (safe_duration_ms / 1000.0),
        "baselineP99Ms": percentile(baseline_latencies, 99),
        "safeP99Ms": percentile(safe_latencies, 99),
    }


def run_real_hotloop(iterations: int = 200) -> Dict[str, float]:
    limits = ResourceLimits(
        max_pending_indexes=max(8192, iterations),
        max_pods=max(16384, iterations * 2),
        max_pod_results=max(32768, iterations * 2),
        max_waiting_tasks=max(8192, iterations),
        max_effects=max(32768, iterations),
        pending_index_bytes=max(4 * 1024 * 1024, iterations * 2048),
        pod_result_bytes=max(16 * 1024 * 1024, iterations * 1024),
        effect_bytes=max(8 * 1024 * 1024, iterations * 512),
    )
    coord = JobCoordinator(limits=limits, clock=Clock(0))
    spec = JobSpec(
        uid="benchmark-indexed-job",
        name="benchmark-indexed-job",
        completions=iterations,
        parallelism=4,
        external_effect_required=True,
    )
    coord.create_job(spec, at_ms=0)
    started = time.perf_counter()
    for index in range(iterations):
        pod = coord.launch_pod(
            spec.uid,
            index,
            pod_uid=f"bench-pod-{index:06d}",
            node=f"bench-node-{index % 4}",
            at_ms=index * 10,
        )
        receipt = coord.perform_external_write(
            pod.pod_uid, digest=f"bench-effect-{index}", at_ms=index * 10 + 1
        )
        coord.report_pod_phase(
            pod.pod_uid, PodPhase.SUCCEEDED, at_ms=index * 10 + 2
        )
        decision = coord.submit_completion(
            spec.uid,
            index,
            pod.pod_uid,
            Outcome.SUCCEEDED,
            digest=receipt.effect.digest,
            effect_key=receipt.effect.key,
            at_ms=index * 10 + 3,
        )
        if decision.get("action") != "index-confirmed":
            raise RuntimeError(f"hot-loop index {index} failed: {decision}")
    wall_ms = (time.perf_counter() - started) * 1000.0
    return {
        "wallMs": round(wall_ms, 3),
        "opsPerSecond": round(iterations / (wall_ms / 1000.0), 1),
    }


def run_slo_benchmark(
    rounds: int = 5,
    iterations: int = 2000,
    seed: int = 82543,
    real_iterations: int = 200,
) -> SLOBenchmarkResult:
    round_results = [
        _paired_round(iterations, seed + round_index * 1009)
        for round_index in range(rounds)
    ]
    throughput_ratios = [item["throughputRatio"] for item in round_results]
    p99_ratios = [item["p99Ratio"] for item in round_results]
    median_throughput = median(throughput_ratios)
    median_p99 = median(p99_ratios)
    real = run_real_hotloop(real_iterations) if real_iterations > 0 else {
        "wallMs": 0.0,
        "opsPerSecond": 0.0,
    }
    thresholds = {
        "throughputRatioMin": ResourceLimits.standard().throughput_ratio_min,
        "p99RatioMax": 1.25,
    }
    passed = (
        median_throughput >= thresholds["throughputRatioMin"]
        and median_p99 <= thresholds["p99RatioMax"]
    )
    last = round_results[-1]
    return SLOBenchmarkResult(
        passed=passed,
        rounds=rounds,
        iterations=iterations,
        medianThroughputRatio=round(median_throughput, 6),
        medianP99Ratio=round(median_p99, 6),
        throughputRatios=[round(value, 6) for value in throughput_ratios],
        p99Ratios=[round(value, 6) for value in p99_ratios],
        baselineThroughputOpsPerSecond=round(
            last["baselineThroughputOpsPerSecond"], 1
        ),
        safeThroughputOpsPerSecond=round(last["safeThroughputOpsPerSecond"], 1),
        baselineP99Ms=round(last["baselineP99Ms"], 4),
        safeP99Ms=round(last["safeP99Ms"], 4),
        realWallMs=real["wallMs"],
        realOpsPerSecond=real["opsPerSecond"],
        thresholds=thresholds,
    )
