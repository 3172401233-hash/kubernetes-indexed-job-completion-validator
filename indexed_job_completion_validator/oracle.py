"""Independent invariant checker for a coordinator run."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional

from .coordinator import JobCoordinator
from .models import CheckResult, JobPhase


@dataclass
class OracleReport:
    passed: bool
    violations: List[str] = field(default_factory=list)
    checks: List[CheckResult] = field(default_factory=list)
    metrics: Dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "passed": self.passed,
            "violations": list(self.violations),
            "checks": [check.to_dict() for check in self.checks],
            "metrics": dict(self.metrics),
        }


def _check(
    checks: List[CheckResult],
    violations: List[str],
    group: str,
    name: str,
    passed: bool,
    detail: str,
    metrics: Optional[Dict[str, Any]] = None,
) -> bool:
    checks.append(CheckResult(group, name, bool(passed), detail, metrics or {}))
    if not passed:
        violations.append(f"{group}:{name}: {detail}")
    return bool(passed)


def verify_runtime(
    coord: JobCoordinator,
    *,
    group: str = "runtime-invariants",
    recovery_observations: Optional[List[Dict[str, Any]]] = None,
) -> OracleReport:
    checks: List[CheckResult] = []
    violations: List[str] = []

    memory = coord.memory_stats()
    for surface, stats in memory.items():
        if surface == "externalEffects":
            surface_stats = stats
        else:
            surface_stats = stats
        _check(
            checks,
            violations,
            group,
            f"memory-cap-{surface}",
            stats.get("withinLimits", False),
            f"{stats['items']}/{stats['maxItems']} items, "
            f"{stats['usedBytes']}/{stats['maxBytes']} bytes",
            {
                "peakItems": stats.get("peakItems", stats["items"]),
                "peakBytes": stats.get("peakBytes", stats["usedBytes"]),
                "evictions": stats.get("evictions", 0),
                "rejected": stats.get("rejected", 0),
            },
        )

    events = coord.events.items()
    grants: Dict[TupleStr, List[Dict[str, Any]]] = {}  # type: ignore[name-defined]
    lease_by_id: Dict[str, Dict[str, Any]] = {}
    for event in events:
        event_type = event.get("type")
        if event_type == "lease_granted":
            identity = (event.get("jobUid"), event.get("index"))
            interval = {
                "leaseId": event.get("leaseId"),
                "generation": event.get("generation"),
                "podUid": event.get("podUid"),
                "startSeq": event.get("seq"),
                "startAtMs": event.get("atMs"),
                "endSeq": None,
                "endAtMs": None,
                "endReason": None,
            }
            grants.setdefault(identity, []).append(interval)
            lease_by_id[event.get("leaseId")] = interval
        elif event_type == "lease_ended":
            interval = lease_by_id.get(event.get("leaseId"))
            if interval is not None:
                interval["endSeq"] = event.get("seq")
                interval["endAtMs"] = event.get("atMs")
                interval["endReason"] = event.get("reason")

    overlapping_intervals = 0
    for identity, intervals in grants.items():
        intervals.sort(key=lambda item: item["startSeq"] or 0)
        for previous, current in zip(intervals, intervals[1:]):
            previous_end = previous["endSeq"]
            if previous_end is None or (current["startSeq"] or 0) < previous_end:
                overlapping_intervals += 1
                violations.append(
                    f"overlapping lease for {identity}: "
                    f"{previous['leaseId']} -> {current['leaseId']}"
                )
    _check(
        checks,
        violations,
        group,
        "single-active-generation-per-index",
        overlapping_intervals == 0,
        f"{overlapping_intervals} overlapping lease intervals",
        {"grantCount": len(lease_by_id), "overlappingIntervals": overlapping_intervals},
    )

    total_confirmed = 0
    duplicate_confirmation_results = 0
    late_fences = 0
    stale_result_fences = 0
    duplicate_claim_rejections = 0
    finalizers_remaining_for_terminal = 0
    reopened_jobs = 0

    for event in events:
        if event.get("type") == "late_result_fenced":
            late_fences += 1
        elif event.get("type") == "result_generation_fenced":
            stale_result_fences += 1
        elif event.get("type") == "duplicate_claim_rejected":
            duplicate_claim_rejections += 1

    for job in coord.jobs.values():
        job_uid = job.uid
        indexes = set(range(job.spec.completions))
        confirmed_indexes = set(job.confirmed.keys())
        _check(
            checks,
            violations,
            group,
            f"confirmed-index-range-{job_uid}",
            confirmed_indexes <= indexes,
            f"confirmed={sorted(confirmed_indexes)} completions={job.spec.completions}",
        )
        if job.phase == JobPhase.COMPLETE:
            _check(
                checks,
                violations,
                group,
                f"complete-only-after-all-results-{job_uid}",
                job.all_indexes_confirmed() and job.completed_at_ms is not None,
                f"confirmed={job.confirmed_count()}/{job.spec.completions} "
                f"completedAt={job.completed_at_ms}",
                {"completedAtMs": job.completed_at_ms},
            )
            finalizer = coord.finalizers.get(job.finalizer_key or job.spec.key)
            if finalizer is not None:
                finalizers_remaining_for_terminal += 1
        if job.phase in (JobPhase.COMPLETE, JobPhase.CANCELLED):
            finalizer = coord.finalizers.get(job.finalizer_key or job.spec.key)
            if finalizer is not None:
                finalizers_remaining_for_terminal += 1

        pending_for_job = [
            record
            for _, record in coord.pending_indexes.items()
            if record.job_uid == job_uid
        ]
        if job.phase == JobPhase.COMPLETE:
            _check(
                checks,
                violations,
                group,
                f"no-pending-index-after-complete-{job_uid}",
                not pending_for_job,
                f"{len(pending_for_job)} pending records remain",
            )

        for index, confirmed in job.confirmed.items():
            total_confirmed += 1
            result = coord.pod_results.get(confirmed.result_id)
            result_ok = (
                result is not None
                and result.accepted
                and result.outcome.value == "Succeeded"
                and result.generation == confirmed.generation
                and result.pod_uid == confirmed.pod_uid
            )
            _check(
                checks,
                violations,
                group,
                f"confirmed-result-binding-{job_uid}-{index}",
                result_ok,
                "confirmed record must bind one accepted successful result and generation",
                {
                    "resultId": confirmed.result_id,
                    "podUid": confirmed.pod_uid,
                    "generation": confirmed.generation,
                    "resultFound": result is not None,
                },
            )

            effect = (
                coord.ledger.get(confirmed.effect_key)
                if confirmed.effect_key
                else None
            )
            effect_ok = (
                effect is not None
                and effect.key
                and effect.job_uid == job_uid
                and effect.index == index
                and effect.backend_writes == 1
            )
            _check(
                checks,
                violations,
                group,
                f"exactly-one-external-effect-{job_uid}-{index}",
                effect_ok,
                "stable effect key must have exactly one backend write",
                {
                    "effectKey": confirmed.effect_key,
                    "backendWrites": effect.backend_writes if effect else 0,
                    "dedupHits": effect.dedup_hits if effect else 0,
                },
            )

    confirmation_actions = [
        result
        for result in coord.pod_results.values()
        if result.action in (
            "index-confirmed",
            "recovered-from-pod-status-and-effect-ledger",
            "recovered-from-effect-ledger",
        )
    ]
    keys = [(result.job_uid, result.index) for result in confirmation_actions]
    duplicate_confirmation_results = len(keys) - len(set(keys))
    _check(
        checks,
        violations,
        group,
        "one-winning-confirmation-per-index",
        duplicate_confirmation_results == 0
        and len(confirmation_actions) == total_confirmed,
        f"confirmationResults={len(confirmation_actions)} confirmedIndexes={total_confirmed} "
        f"duplicateKeys={duplicate_confirmation_results}",
        {
            "confirmationResults": len(confirmation_actions),
            "confirmedIndexes": total_confirmed,
            "duplicateConfirmationKeys": duplicate_confirmation_results,
        },
    )
    _check(
        checks,
        violations,
        group,
        "no-finalizer-stuck-on-terminal-jobs",
        finalizers_remaining_for_terminal == 0,
        f"{finalizers_remaining_for_terminal} terminal jobs still have finalizers",
    )

    recovery_observations = recovery_observations or []
    max_recovery_ms = 0
    deadline_violations = []
    for observation in recovery_observations:
        latency = int(observation.get("convergedAtMs", 0)) - int(
            observation.get("faultAtMs", 0)
        )
        deadline = int(observation.get("deadlineMs", coord.limits.recovery_deadline_ms))
        max_recovery_ms = max(max_recovery_ms, latency)
        if latency > deadline:
            deadline_violations.append(observation.get("name", "unknown"))
    _check(
        checks,
        violations,
        group,
        "fault-recovery-within-five-seconds",
        not deadline_violations,
        f"maxRecoveryLatencyMs={max_recovery_ms} deadline=5000 "
        f"violations={deadline_violations}",
        {"maxRecoveryLatencyMs": max_recovery_ms, "observations": recovery_observations},
    )

    metrics = {
        "jobs": len(coord.jobs),
        "confirmedIndexes": total_confirmed,
        "backendExternalWrites": coord.ledger.total_backend_writes,
        "effectDedupHits": coord.ledger.total_dedup_hits,
        "lateResultsFenced": late_fences,
        "staleResultsFenced": stale_result_fences,
        "duplicateClaimRejections": duplicate_claim_rejections,
        "overlappingLeaseIntervals": overlapping_intervals,
        "finalizersRemainingForTerminal": finalizers_remaining_for_terminal,
        "maxRecoveryLatencyMs": max_recovery_ms,
        "memory": memory,
    }
    return OracleReport(not violations, violations, checks, metrics)


# Typing alias kept local to avoid importing Tuple at runtime in annotations.
TupleStr = tuple  # pragma: no cover
