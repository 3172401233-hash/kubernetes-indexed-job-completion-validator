"""Real item and byte budgets for every unbounded-looking state surface."""

from __future__ import annotations

from dataclasses import dataclass, asdict
from typing import Any, Dict


@dataclass(frozen=True)
class ResourceLimits:
    max_jobs: int = 128
    max_index_records: int = 8192
    max_pending_indexes: int = 4096
    max_pods: int = 16384
    max_pod_results: int = 32768
    max_finalizers: int = 8192
    max_waiting_tasks: int = 8192
    max_effects: int = 32768
    max_trace_events: int = 20000

    job_bytes: int = 4 * 1024 * 1024
    index_bytes: int = 8 * 1024 * 1024
    pending_index_bytes: int = 4 * 1024 * 1024
    pod_bytes: int = 8 * 1024 * 1024
    pod_result_bytes: int = 16 * 1024 * 1024
    finalizer_bytes: int = 2 * 1024 * 1024
    waiting_task_bytes: int = 4 * 1024 * 1024
    effect_bytes: int = 8 * 1024 * 1024
    trace_bytes: int = 4 * 1024 * 1024

    recovery_deadline_ms: int = 5000
    throughput_ratio_min: float = 0.75

    @classmethod
    def standard(cls) -> "ResourceLimits":
        return cls()

    @classmethod
    def tiny(cls) -> "ResourceLimits":
        budget = 65536
        return cls(
            max_jobs=4,
            max_index_records=16,
            max_pending_indexes=16,
            max_pods=64,
            max_pod_results=64,
            max_finalizers=8,
            max_waiting_tasks=32,
            max_effects=64,
            max_trace_events=64,
            job_bytes=budget,
            index_bytes=budget,
            pending_index_bytes=budget,
            pod_bytes=budget,
            pod_result_bytes=budget,
            finalizer_bytes=budget,
            waiting_task_bytes=budget,
            effect_bytes=budget,
            trace_bytes=budget,
            recovery_deadline_ms=5000,
            throughput_ratio_min=0.75,
        )

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)
