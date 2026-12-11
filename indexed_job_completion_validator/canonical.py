"""Deterministic canonical incident derived from the task narrative."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional

from .coordinator import JobCoordinator
from .errors import LeaseConflict, TerminalJobError
from .legacy import run_naive_incident
from .limits import ResourceLimits
from .models import CheckResult, JobPhase, JobSpec, Outcome, PodPhase
from .oracle import verify_runtime, _check
from .timing import Clock


PRIMARY_UID = "job-indexed-primary"
UNAFPECTED_UID = "job-unaffected-batch"
CANCEL_UID = "job-cancel-retry-batch"


@dataclass
class CanonicalRun:
    passed: bool
    coord: JobCoordinator
    checks: List[CheckResult] = field(default_factory=list)
    violations: List[str] = field(default_factory=list)
    oracle_report: Optional[Dict[str, Any]] = None
    naive: Dict[str, Any] = field(default_factory=dict)
    timeline: List[Dict[str, Any]] = field(default_factory=list)
    metrics: Dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "passed": self.passed,
            "checks": [check.to_dict() for check in self.checks],
            "violations": list(self.violations),
            "oracle": self.oracle_report,
            "naive": {
                key: value
                for key, value in self.naive.items()
                if key not in ("controller", "job")
            },
            "timeline": list(self.timeline),
            "metrics": dict(self.metrics),
        }


def run_canonical(limits: Optional[ResourceLimits] = None) -> CanonicalRun:
    limits = limits or ResourceLimits.standard()
    clock = Clock(0)
    coord = JobCoordinator(limits=limits, clock=clock)
    checks: List[CheckResult] = []
    violations: List[str] = []
    timeline: List[Dict[str, Any]] = []
    observations: List[Dict[str, Any]] = []

    def record(name: str, at_ms: int, **details: Any) -> None:
        entry = {"name": name, "atMs": at_ms, **details}
        timeline.append(entry)

    def observe(name: str, fault_at: int, converged_at: int) -> None:
        observations.append(
            {
                "name": name,
                "faultAtMs": fault_at,
                "convergedAtMs": converged_at,
                "deadlineMs": limits.recovery_deadline_ms,
                "latencyMs": converged_at - fault_at,
            }
        )

    naive = run_naive_incident()

    primary_spec = JobSpec(
        uid=PRIMARY_UID,
        name="indexed-batch",
        completions=8,
        parallelism=4,
        max_attempts=3,
        recovery_deadline_ms=5000,
    )
    unaffected_spec = JobSpec(
        uid=UNAFPECTED_UID,
        name="unaffected-batch",
        completions=3,
        parallelism=3,
    )
    cancel_spec = JobSpec(
        uid=CANCEL_UID,
        name="cancel-retry-batch",
        completions=4,
        parallelism=4,
        max_attempts=3,
    )
    coord.create_job(primary_spec, at_ms=0)
    coord.create_job(unaffected_spec, at_ms=0)
    coord.create_job(cancel_spec, at_ms=0)
    record("jobs-created", 0, primary=8, unaffected=3, cancel=4)

    # An unrelated Job keeps progressing while the primary Job is faulting.
    for index in range(3):
        launch_at = 100 + index * 50
        write_at = launch_at + 20
        done_at = 200 + index * 100
        pod = coord.launch_pod(
            UNAFPECTED_UID,
            index,
            pod_uid=f"unaffected-{index}-winner",
            name=f"unaffected-batch-{index}",
            node=f"node-unaffected-{index}",
            at_ms=launch_at,
        )
        receipt = coord.perform_external_write(
            pod.pod_uid, digest=f"unaffected-effect-{index}", at_ms=write_at
        )
        coord.report_pod_phase(
            pod.pod_uid, PodPhase.SUCCEEDED, at_ms=done_at
        )
        decision = coord.submit_completion(
            UNAFPECTED_UID,
            index,
            pod.pod_uid,
            Outcome.SUCCEEDED,
            digest=receipt.effect.digest,
            effect_key=receipt.effect.key,
            at_ms=done_at,
        )
        assert decision["accepted"] is True
    unaffected_finalizer = coord.reconcile_finalizer(
        UNAFPECTED_UID, at_ms=500
    )
    record(
        "unaffected-job-complete",
        500,
        finalizerRemoved=unaffected_finalizer.get("removed", False),
    )

    # Index 0: ordinary successful completion.
    p0 = coord.launch_pod(
        PRIMARY_UID, 0, pod_uid="primary-0-a", node="node-a", at_ms=100
    )
    r0 = coord.perform_external_write(
        p0.pod_uid, digest="primary-effect-index-0", at_ms=120
    )
    coord.report_pod_phase(p0.pod_uid, PodPhase.SUCCEEDED, at_ms=200)
    d0 = coord.submit_completion(
        PRIMARY_UID,
        0,
        p0.pod_uid,
        Outcome.SUCCEEDED,
        digest=r0.effect.digest,
        effect_key=r0.effect.key,
        at_ms=200,
    )
    assert d0["action"] == "index-confirmed"
    record("primary-index-0-confirmed", 200)

    # Index 1: a failed attempt is recorded but does not consume the index.
    p1a = coord.launch_pod(
        PRIMARY_UID, 1, pod_uid="primary-1-a", node="node-a", at_ms=100
    )
    coord.report_pod_phase(
        p1a.pod_uid, PodPhase.FAILED, at_ms=180, reason="container crash"
    )
    d1_failed = coord.submit_completion(
        PRIMARY_UID, 1, p1a.pod_uid, Outcome.FAILED, at_ms=190
    )
    assert d1_failed["action"] == "failed-attempt-retry-scheduled"
    p1b = coord.launch_pod(
        PRIMARY_UID, 1, pod_uid="primary-1-b", node="node-b", at_ms=700
    )
    r1 = coord.perform_external_write(
        p1b.pod_uid, digest="primary-effect-index-1", at_ms=720
    )
    coord.report_pod_phase(p1b.pod_uid, PodPhase.SUCCEEDED, at_ms=800)
    d1 = coord.submit_completion(
        PRIMARY_UID,
        1,
        p1b.pod_uid,
        Outcome.SUCCEEDED,
        digest=r1.effect.digest,
        effect_key=r1.effect.key,
        at_ms=800,
    )
    assert d1["action"] == "index-confirmed"
    record("primary-index-1-retry-confirmed", 800, failedGeneration=1, winnerGeneration=2)

    # Index 2: concurrent duplicate claim is rejected by the index CAS lease.
    p2a = coord.launch_pod(
        PRIMARY_UID, 2, pod_uid="primary-2-a", node="node-a", at_ms=100
    )
    r2 = coord.perform_external_write(
        p2a.pod_uid, digest="primary-effect-index-2", at_ms=120
    )
    duplicate_claim_error: Optional[str] = None
    try:
        coord.launch_pod(
            PRIMARY_UID,
            2,
            pod_uid="primary-2-b-duplicate",
            node="node-b",
            at_ms=150,
        )
    except LeaseConflict as exc:
        duplicate_claim_error = str(exc)
    _check(
        checks,
        violations,
        "canonical-incident",
        "concurrent-same-index-claim-rejected",
        duplicate_claim_error is not None,
        duplicate_claim_error or "duplicate claim was incorrectly accepted",
    )
    coord.report_pod_phase(p2a.pod_uid, PodPhase.SUCCEEDED, at_ms=250)
    d2 = coord.submit_completion(
        PRIMARY_UID,
        2,
        p2a.pod_uid,
        Outcome.SUCCEEDED,
        digest=r2.effect.digest,
        effect_key=r2.effect.key,
        at_ms=250,
    )
    assert d2["action"] == "index-confirmed"
    record("primary-index-2-duplicate-fenced", 250)

    # Index 3: node failure and controller restart; replacement uses gen 2 and
    # the stable effect key deduplicates the delayed old execution.
    p3_old = coord.launch_pod(
        PRIMARY_UID, 3, pod_uid="primary-3-old", node="node-fault", at_ms=100
    )
    r3_old = coord.perform_external_write(
        p3_old.pod_uid, digest="primary-effect-index-3", at_ms=150
    )
    node3_failure = coord.fail_node("node-fault", at_ms=400)
    restart_node3 = coord.restart_controller(
        at_ms=500, reason="node-failure-and-controller-restart"
    )
    p3_new = coord.launch_pod(
        PRIMARY_UID, 3, pod_uid="primary-3-new", node="node-healthy", at_ms=900
    )
    r3_new = coord.perform_external_write(
        p3_new.pod_uid, digest="primary-effect-index-3", at_ms=950
    )
    coord.report_pod_phase(p3_new.pod_uid, PodPhase.SUCCEEDED, at_ms=1000)
    d3 = coord.submit_completion(
        PRIMARY_UID,
        3,
        p3_new.pod_uid,
        Outcome.SUCCEEDED,
        digest=r3_new.effect.digest,
        effect_key=r3_new.effect.key,
        at_ms=1000,
    )
    assert d3["action"] == "index-confirmed"
    observe("index3-node-failure-replacement", 400, 1000)
    _check(
        checks,
        violations,
        "canonical-incident",
        "index3-effect-ledger-writes-once",
        r3_old.created is True
        and r3_new.created is False
        and r3_new.dedup_hit is True
        and coord.ledger.get(r3_new.effect.key).backend_writes == 1,
        f"oldCreated={r3_old.created} newCreated={r3_new.created} "
        f"dedup={r3_new.dedup_hit} backendWrites="
        f"{coord.ledger.get(r3_new.effect.key).backend_writes}",
        {"nodeFailure": node3_failure, "restart": restart_node3},
    )
    record("primary-index-3-recovered", 1000)

    # Index 4: Pod succeeded and external effect committed, but the controller's
    # completion event/result is lost in a restart. Recovery rebuilds it from
    # the authoritative Pod phase and effect ledger.
    p4 = coord.launch_pod(
        PRIMARY_UID, 4, pod_uid="primary-4-lost-result", node="node-b", at_ms=100
    )
    r4 = coord.perform_external_write(
        p4.pod_uid, digest="primary-effect-index-4", at_ms=150
    )
    coord.report_pod_phase(
        p4.pod_uid, PodPhase.SUCCEEDED, at_ms=250, finished_at_ms=250
    )
    restart_lost_result = coord.restart_controller(
        at_ms=500, reason="lost-completion-event-after-restart"
    )
    primary_job = coord.jobs.get(PRIMARY_UID)
    index4_confirmed = 4 in primary_job.confirmed
    observe("index4-lost-result-reconciliation", 250, 500)
    _check(
        checks,
        violations,
        "canonical-incident",
        "lost-index-result-rebuilt-from-pod-and-ledger",
        index4_confirmed
        and restart_lost_result["recoveredCompletedPods"] >= 1
        and r4.effect.backend_writes == 1,
        f"index4Confirmed={index4_confirmed} recovery={restart_lost_result}",
    )
    record("primary-index-4-result-recovered", 500)

    # Index 5: an unknown completion outcome is reconciled via the effect ledger.
    p5 = coord.launch_pod(
        PRIMARY_UID, 5, pod_uid="primary-5-unknown", node="node-c", at_ms=100
    )
    r5 = coord.perform_external_write(
        p5.pod_uid, digest="primary-effect-index-5", at_ms=120
    )
    d5_unknown = coord.submit_completion(
        PRIMARY_UID,
        5,
        p5.pod_uid,
        Outcome.UNKNOWN,
        digest=r5.effect.digest,
        effect_key=r5.effect.key,
        at_ms=200,
    )
    assert d5_unknown["action"] == "uncertain-result-reconcile-queued"
    coord.reconcile_due(at_ms=600)
    primary_job = coord.jobs.get(PRIMARY_UID)
    assert 5 in primary_job.confirmed
    observe("index5-unknown-effect-reconcile", 200, 600)
    record("primary-index-5-unknown-reconciled", 600)

    # Index 6: another normal index.
    p6 = coord.launch_pod(
        PRIMARY_UID, 6, pod_uid="primary-6-a", node="node-a", at_ms=500
    )
    r6 = coord.perform_external_write(
        p6.pod_uid, digest="primary-effect-index-6", at_ms=520
    )
    coord.report_pod_phase(p6.pod_uid, PodPhase.SUCCEEDED, at_ms=600)
    d6 = coord.submit_completion(
        PRIMARY_UID,
        6,
        p6.pod_uid,
        Outcome.SUCCEEDED,
        digest=r6.effect.digest,
        effect_key=r6.effect.key,
        at_ms=600,
    )
    assert d6["action"] == "index-confirmed"
    record("primary-index-6-confirmed", 600)

    # Index 7: a second node failure/restart and retry generation.
    p7_old = coord.launch_pod(
        PRIMARY_UID, 7, pod_uid="primary-7-old", node="node-fault-2", at_ms=800
    )
    r7_old = coord.perform_external_write(
        p7_old.pod_uid, digest="primary-effect-index-7", at_ms=850
    )
    coord.fail_node("node-fault-2", at_ms=900)
    coord.restart_controller(at_ms=1000, reason="second-controller-restart")
    p7_new = coord.launch_pod(
        PRIMARY_UID, 7, pod_uid="primary-7-new", node="node-a", at_ms=1400
    )
    r7_new = coord.perform_external_write(
        p7_new.pod_uid, digest="primary-effect-index-7", at_ms=1450
    )
    coord.report_pod_phase(p7_new.pod_uid, PodPhase.SUCCEEDED, at_ms=1500)
    d7 = coord.submit_completion(
        PRIMARY_UID,
        7,
        p7_new.pod_uid,
        Outcome.SUCCEEDED,
        digest=r7_new.effect.digest,
        effect_key=r7_new.effect.key,
        at_ms=1500,
    )
    assert d7["action"] == "index-confirmed"
    observe("index7-second-node-failure", 900, 1500)
    record("primary-all-indexes-confirmed", 1500, confirmed=8)

    # Process the bounded waiting queue and finalizer cleanup.
    processed_tasks = coord.reconcile_due(at_ms=1800)
    primary_job = coord.jobs.get(PRIMARY_UID)
    primary_finalizer = coord.finalizers.get(primary_job.finalizer_key)
    observe("primary-finalizer-removal", 1500, 1800)
    _check(
        checks,
        violations,
        "canonical-incident",
        "primary-job-complete-and-finalizer-removed",
        primary_job.phase == JobPhase.COMPLETE
        and primary_job.confirmed_count() == 8
        and primary_finalizer is None,
        f"phase={primary_job.phase.value} confirmed={primary_job.confirmed_count()} "
        f"finalizerPresent={primary_finalizer is not None} tasksProcessed={processed_tasks}",
        {"processedWaitingTasks": processed_tasks},
    )
    record("primary-finalizer-removed", 1800)

    signature_before_restart = coord.job_signature(PRIMARY_UID)
    post_complete_restart = coord.restart_controller(
        at_ms=2200, reason="post-complete-controller-restart"
    )
    signature_after_restart = coord.job_signature(PRIMARY_UID)
    _check(
        checks,
        violations,
        "canonical-incident",
        "restart-does-not-change-complete-terminal-state",
        signature_before_restart == signature_after_restart,
        f"signatureBefore={signature_before_restart} signatureAfter={signature_after_restart}",
        {"restart": post_complete_restart},
    )
    cancel_complete = coord.request_cancel(PRIMARY_UID, at_ms=2400)
    signature_after_cancel_attempt = coord.job_signature(PRIMARY_UID)
    _check(
        checks,
        violations,
        "canonical-incident",
        "cancel-after-complete-is-ignored",
        cancel_complete.get("cancelled") is False
        and signature_after_cancel_attempt["phase"] == "Complete"
        and signature_after_cancel_attempt == signature_after_restart,
        str(cancel_complete),
    )

    # Old Pods recover after Complete and submit delayed results.
    coord.report_pod_phase(
        p3_old.pod_uid, PodPhase.SUCCEEDED, at_ms=3200, reason="node-recovered"
    )
    late_d3 = coord.submit_completion(
        PRIMARY_UID,
        3,
        p3_old.pod_uid,
        Outcome.SUCCEEDED,
        digest="primary-effect-index-3",
        effect_key=r3_new.effect.key,
        generation=1,
        at_ms=3200,
    )
    signature_after_late_3 = coord.job_signature(PRIMARY_UID)
    coord.report_pod_phase(p4.pod_uid, PodPhase.SUCCEEDED, at_ms=3400)
    late_d4 = coord.submit_completion(
        PRIMARY_UID,
        4,
        p4.pod_uid,
        Outcome.SUCCEEDED,
        digest=r4.effect.digest,
        effect_key=r4.effect.key,
        generation=1,
        at_ms=3400,
    )
    signature_after_late_4 = coord.job_signature(PRIMARY_UID)
    coord.restart_controller(at_ms=3600, reason="final-post-incident-restart")
    signature_final = coord.job_signature(PRIMARY_UID)
    _check(
        checks,
        violations,
        "canonical-incident",
        "late-old-result-fenced-without-reopening-complete-job",
        late_d3.get("accepted") is False
        and late_d3.get("action") == "late-result-fenced"
        and late_d4.get("accepted") is True
        and late_d4.get("action") == "idempotent-duplicate-after-complete"
        and signature_after_late_3 == signature_after_restart
        and signature_after_late_4 == signature_after_restart
        and signature_final == signature_after_restart,
        f"lateIndex3={late_d3} lateIndex4={late_d4} finalPhase={signature_final['phase']}",
    )
    record("late-results-and-final-restart", 3600)

    # Separate cancellation/retry job: one committed effect, one failed attempt
    # with a queued retry, then cancellation removes waiting work and finalizer.
    c0 = coord.launch_pod(
        CANCEL_UID, 0, pod_uid="cancel-0-winner", node="node-cancel-a", at_ms=2500
    )
    rc0 = coord.perform_external_write(
        c0.pod_uid, digest="cancel-effect-0", at_ms=2520
    )
    coord.report_pod_phase(c0.pod_uid, PodPhase.SUCCEEDED, at_ms=2600)
    dc0 = coord.submit_completion(
        CANCEL_UID,
        0,
        c0.pod_uid,
        Outcome.SUCCEEDED,
        digest=rc0.effect.digest,
        effect_key=rc0.effect.key,
        at_ms=2600,
    )
    assert dc0["action"] == "index-confirmed"

    c1 = coord.launch_pod(
        CANCEL_UID, 1, pod_uid="cancel-1-active", node="node-cancel-b", at_ms=2500
    )
    rc1 = coord.perform_external_write(
        c1.pod_uid, digest="cancel-effect-1", at_ms=2520
    )
    c2 = coord.launch_pod(
        CANCEL_UID, 2, pod_uid="cancel-2-failed", node="node-cancel-a", at_ms=2500
    )
    coord.report_pod_phase(
        c2.pod_uid, PodPhase.FAILED, at_ms=2650, reason="transient failure"
    )
    dc2 = coord.submit_completion(
        CANCEL_UID, 2, c2.pod_uid, Outcome.FAILED, at_ms=2650
    )
    assert dc2["action"] == "failed-attempt-retry-scheduled"
    cancel_result = coord.request_cancel(CANCEL_UID, at_ms=2700)
    coord.report_pod_phase(c1.pod_uid, PodPhase.FAILED, at_ms=2800, reason="SIGTERM")
    cancel_finalizer = coord.reconcile_finalizer(CANCEL_UID, at_ms=2900)
    coord.reconcile_due(at_ms=3000)
    cancel_job = coord.jobs.get(CANCEL_UID)
    cancel_effects = coord.ledger.for_job(CANCEL_UID)
    launch_after_cancel_error: Optional[str] = None
    try:
        coord.launch_pod(CANCEL_UID, 3, pod_uid="cancel-3-after-cancel", at_ms=3100)
    except TerminalJobError as exc:
        launch_after_cancel_error = str(exc)
    _check(
        checks,
        violations,
        "canonical-incident",
        "cancellation-removes-retries-finalizer-and-does-not-duplicate-effects",
        cancel_result.get("cancelled") is True
        and cancel_job.phase == JobPhase.CANCELLED
        and cancel_finalizer.get("removed") is True
        and launch_after_cancel_error is not None
        and len(cancel_effects) == 2
        and all(effect.backend_writes == 1 for effect in cancel_effects),
        f"cancel={cancel_result} finalizer={cancel_finalizer} "
        f"effects={[(e.index, e.backend_writes) for e in cancel_effects]} "
        f"launchError={launch_after_cancel_error}",
        {"cancelResult": cancel_result},
    )
    record("cancel-job-cleanup-complete", 3000)

    unaffected_job = coord.jobs.get(UNAFPECTED_UID)
    _check(
        checks,
        violations,
        "canonical-incident",
        "unaffected-job-remains-complete-and-isolated",
        unaffected_job.phase == JobPhase.COMPLETE
        and unaffected_job.confirmed_count() == 3
        and coord.finalizers.get(unaffected_job.finalizer_key) is None
        and all(
            effect.job_uid == UNAFPECTED_UID
            and effect.backend_writes == 1
            for effect in coord.ledger.for_job(UNAFPECTED_UID)
        ),
        f"phase={unaffected_job.phase.value} confirmed={unaffected_job.confirmed_count()}",
    )

    oracle = verify_runtime(coord, recovery_observations=observations)
    checks.extend(oracle.checks)
    violations.extend(oracle.violations)

    _check(
        checks,
        violations,
        "canonical-negative-control",
        "naive-controller-reproduces-all-task-failures",
        naive["reproduced"] is True,
        f"duplicateWrites={naive['duplicateWriteCount']} "
        f"lostStatus={naive['lostIndexStatusComplete']} "
        f"lostResultMissing={naive['lostIndexResultMissingAfterCrash']} "
        f"phase={naive['jobPhaseAfterLateResult']} "
        f"finalizerStuck={naive['finalizerStuck']}",
        {
            "duplicateWriteCount": naive["duplicateWriteCount"],
            "jobPhaseAfterLateResult": naive["jobPhaseAfterLateResult"],
            "finalizerStuck": naive["finalizerStuck"],
        },
    )

    memory = coord.memory_stats()
    memory_ok = all(surface["withinLimits"] for surface in memory.values())
    _check(
        checks,
        violations,
        "canonical-memory",
        "all-canonical-state-surfaces-within-budgets",
        memory_ok,
        "; ".join(
            f"{name}:{stats['items']}/{stats['maxItems']},"
            f"{stats['usedBytes']}/{stats['maxBytes']}"
            for name, stats in memory.items()
        ),
        memory,
    )

    metrics = {
        "primaryConfirmed": primary_job.confirmed_count(),
        "unaffectedConfirmed": unaffected_job.confirmed_count(),
        "cancelPhase": cancel_job.phase.value,
        "backendExternalWrites": coord.ledger.total_backend_writes,
        "effectDedupHits": coord.ledger.total_dedup_hits,
        "lateResultsFenced": sum(
            1 for event in coord.events.items() if event.get("type") == "late_result_fenced"
        ),
        "duplicateClaimsRejected": sum(
            1
            for event in coord.events.items()
            if event.get("type") == "duplicate_claim_rejected"
        ),
        "maxRecoveryLatencyMs": max(item["latencyMs"] for item in observations),
        "eventCount": len(coord.events),
        "memory": memory,
    }
    return CanonicalRun(
        passed=not violations,
        coord=coord,
        checks=checks,
        violations=violations,
        oracle_report=oracle.to_dict(),
        naive=naive,
        timeline=timeline,
        metrics=metrics,
    )
