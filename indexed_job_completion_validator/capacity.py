"""Hard-memory-capacity stress for all four required state surfaces."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, List

from .bounded import AccountedMap, BoundedQueue
from .coordinator import JobCoordinator
from .errors import MemoryLimitError
from .models import (
    CheckResult,
    FinalizerRecord,
    FinalizerState,
    JobSpec,
    Outcome,
    PodPhase,
    ResultSubmission,
    TaskKind,
    WaitingTask,
)
from .oracle import _check
from .limits import ResourceLimits
from .timing import Clock


@dataclass
class CapacityResult:
    passed: bool
    checks: List[CheckResult] = field(default_factory=list)
    stats: Dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "passed": self.passed,
            "checks": [check.to_dict() for check in self.checks],
            "stats": self.stats,
        }


def _expect_memory_error(action, label: str) -> Dict[str, Any]:
    try:
        action()
    except MemoryLimitError as exc:
        return {"rejected": True, "error": str(exc)}
    return {"rejected": False, "error": f"{label} did not enforce its limit"}


def run_capacity_stress(limits: ResourceLimits | None = None) -> CapacityResult:
    limits = limits or ResourceLimits.tiny()
    coord = JobCoordinator(limits=limits, clock=Clock(0))
    checks: List[CheckResult] = []
    violations: List[str] = []
    details: Dict[str, Any] = {}

    cap_spec = JobSpec(
        uid="capacity-primary",
        name="capacity-primary",
        completions=limits.max_pending_indexes,
        parallelism=limits.max_pending_indexes,
    )
    coord.create_job(cap_spec, at_ms=0)
    pending_stats = coord.pending_indexes.stats()
    overflow_job = JobSpec(
        uid="capacity-overflow-job",
        name="capacity-overflow",
        completions=1,
    )
    pending_overflow = _expect_memory_error(
        lambda: coord.create_job(overflow_job, at_ms=1),
        "pending indexes",
    )
    details["pendingIndexes"] = {
        "stats": pending_stats,
        "overflow": pending_overflow,
        "rolledBackJob": coord.jobs.get(overflow_job.uid) is None,
        "rolledBackFinalizer": coord.finalizers.get(overflow_job.key) is None,
    }
    _check(
        checks,
        violations,
        "memory-capacity",
        "pending-indexes-have-hard-item-limit",
        pending_stats["items"] == limits.max_pending_indexes
        and pending_overflow["rejected"] is True
        and details["pendingIndexes"]["rolledBackJob"]
        and details["pendingIndexes"]["rolledBackFinalizer"],
        f"items={pending_stats['items']}/{pending_stats['maxItems']} "
        f"overflowRejected={pending_overflow['rejected']}",
        details["pendingIndexes"],
    )

    for index in range(limits.max_pod_results):
        result = ResultSubmission(
            result_id=f"capacity-result-{index:03d}",
            job_uid="capacity-primary",
            index=index % max(1, limits.max_pending_indexes),
            pod_uid=f"capacity-pod-{index:03d}",
            generation=1,
            outcome=Outcome.SUCCEEDED,
            digest=f"capacity-digest-{index}",
            submitted_at_ms=index,
        )
        coord.pod_results.put(result.result_id, result)
    result_overflow = _expect_memory_error(
        lambda: coord.pod_results.put(
            "capacity-result-overflow",
            ResultSubmission(
                result_id="capacity-result-overflow",
                job_uid="capacity-primary",
                index=0,
                pod_uid="capacity-pod-overflow",
                generation=1,
                outcome=Outcome.SUCCEEDED,
                digest="overflow",
                submitted_at_ms=limits.max_pod_results,
            ),
        ),
        "pod results",
    )
    pod_result_stats = coord.pod_results.stats()
    details["podResults"] = {"stats": pod_result_stats, "overflow": result_overflow}
    _check(
        checks,
        violations,
        "memory-capacity",
        "pod-results-have-hard-item-limit",
        pod_result_stats["items"] == limits.max_pod_results
        and result_overflow["rejected"] is True
        and pod_result_stats["withinLimits"],
        f"items={pod_result_stats['items']}/{pod_result_stats['maxItems']} "
        f"bytes={pod_result_stats['usedBytes']}/{pod_result_stats['maxBytes']}",
        details["podResults"],
    )

    for index in range(limits.max_finalizers - 1):
        key = f"capacity/extra-finalizer-{index:02d}"
        coord.finalizers.put(
            key,
            FinalizerRecord(
                key=key,
                job_uid=f"capacity-extra-job-{index}",
                namespace="capacity",
                name=f"extra-{index}",
                finalizer="batch.kubernetes.io/job-tracking",
                state=FinalizerState.ACTIVE,
                added_at_ms=index,
            ),
        )
    finalizer_overflow = _expect_memory_error(
        lambda: coord.finalizers.put(
            "capacity/finalizer-overflow",
            FinalizerRecord(
                key="capacity/finalizer-overflow",
                job_uid="capacity-overflow-finalizer",
                namespace="capacity",
                name="overflow",
                finalizer="batch.kubernetes.io/job-tracking",
                added_at_ms=999,
            ),
        ),
        "finalizers",
    )
    finalizer_stats = coord.finalizers.stats()
    details["finalizers"] = {"stats": finalizer_stats, "overflow": finalizer_overflow}
    _check(
        checks,
        violations,
        "memory-capacity",
        "finalizers-have-hard-item-limit",
        finalizer_stats["items"] == limits.max_finalizers
        and finalizer_overflow["rejected"] is True
        and finalizer_stats["withinLimits"],
        f"items={finalizer_stats['items']}/{finalizer_stats['maxItems']} "
        f"bytes={finalizer_stats['usedBytes']}/{finalizer_stats['maxBytes']}",
        details["finalizers"],
    )

    for index in range(limits.max_waiting_tasks - 1):
        coord.waiting_tasks.put(
            WaitingTask(
                task_id=f"capacity-wait-{index:03d}",
                kind=TaskKind.JOB_RECONCILE,
                key=f"capacity-wait:{index}",
                job_uid="capacity-primary",
                index=-1,
                enqueued_at_ms=index,
                run_at_ms=index,
                payload_size=64,
            )
        )
    waiting_overflow = _expect_memory_error(
        lambda: coord.waiting_tasks.put(
            WaitingTask(
                task_id="capacity-wait-overflow",
                kind=TaskKind.JOB_RECONCILE,
                key="capacity-wait-overflow",
                job_uid="capacity-primary",
                enqueued_at_ms=999,
                run_at_ms=999,
                payload_size=64,
            )
        ),
        "waiting tasks",
    )
    waiting_stats = coord.waiting_tasks.stats()
    details["waitingTasks"] = {"stats": waiting_stats, "overflow": waiting_overflow}
    _check(
        checks,
        violations,
        "memory-capacity",
        "waiting-tasks-have-hard-item-limit",
        waiting_stats["items"] == limits.max_waiting_tasks
        and waiting_overflow["rejected"] is True
        and waiting_stats["withinLimits"],
        f"items={waiting_stats['items']}/{waiting_stats['maxItems']} "
        f"bytes={waiting_stats['usedBytes']}/{waiting_stats['maxBytes']}",
        details["waitingTasks"],
    )

    byte_map = AccountedMap("byte-budget-map", max_items=1000, max_bytes=1024)
    byte_map.put("small", "x" * 400)
    byte_overflow = _expect_memory_error(
        lambda: byte_map.put("large", "y" * 900), "byte budget"
    )
    byte_queue = BoundedQueue("byte-budget-queue", max_items=100, max_bytes=512)
    byte_queue.put("z" * 400)
    queue_byte_overflow = _expect_memory_error(
        lambda: byte_queue.put("w" * 200), "queue byte budget"
    )
    details["byteBudgets"] = {
        "mapStats": byte_map.stats(),
        "mapOverflow": byte_overflow,
        "queueStats": byte_queue.stats(),
        "queueOverflow": queue_byte_overflow,
    }
    _check(
        checks,
        violations,
        "memory-capacity",
        "byte-budgets-are-enforced-independently-of-item-count",
        byte_overflow["rejected"] is True
        and queue_byte_overflow["rejected"] is True
        and byte_map.stats()["usedBytes"] <= 1024
        and byte_queue.stats()["usedBytes"] <= 512,
        f"map={byte_map.stats()['usedBytes']}/1024 overflow={byte_overflow['rejected']}; "
        f"queue={byte_queue.stats()['usedBytes']}/512 overflow={queue_byte_overflow['rejected']}",
        details["byteBudgets"],
    )

    tiny = JobCoordinator(limits=limits, clock=Clock(0))
    tiny_spec = JobSpec(
        uid="tiny-workload",
        name="tiny-workload",
        completions=2,
        parallelism=2,
    )
    tiny.create_job(tiny_spec, at_ms=0)
    for index in range(2):
        pod = tiny.launch_pod(
            tiny_spec.uid,
            index,
            pod_uid=f"tiny-pod-{index}",
            node=f"tiny-node-{index}",
            at_ms=10 + index,
        )
        receipt = tiny.perform_external_write(
            pod.pod_uid, digest=f"tiny-effect-{index}", at_ms=20 + index
        )
        tiny.report_pod_phase(pod.pod_uid, PodPhase.SUCCEEDED, at_ms=30 + index)
        decision = tiny.submit_completion(
            tiny_spec.uid,
            index,
            pod.pod_uid,
            Outcome.SUCCEEDED,
            digest=receipt.effect.digest,
            effect_key=receipt.effect.key,
            at_ms=30 + index,
        )
        if decision["action"] != "index-confirmed":
            violations.append(f"tiny workload index {index}: {decision}")
    tiny.reconcile_due(at_ms=100)
    tiny_job = tiny.jobs.get(tiny_spec.uid)
    tiny_memory = tiny.memory_stats()
    tiny_memory_ok = all(surface["withinLimits"] for surface in tiny_memory.values())
    _check(
        checks,
        violations,
        "memory-capacity",
        "tiny-profile-end-to-end-workload-converges-under-caps",
        tiny_job.phase.value == "Complete"
        and tiny_job.confirmed_count() == 2
        and tiny.finalizers.get(tiny_spec.key) is None
        and tiny_memory_ok,
        f"phase={tiny_job.phase.value} confirmed={tiny_job.confirmed_count()} "
        f"finalizerAbsent={tiny.finalizers.get(tiny_spec.key) is None} "
        f"memoryOk={tiny_memory_ok}",
        tiny_memory,
    )

    stats = {"stressCoordinator": coord.memory_stats(), "tinyWorkload": tiny_memory, **details}
    return CapacityResult(passed=not violations, checks=checks, stats=stats)
