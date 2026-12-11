"""Seeded chaos campaign with node faults, restarts, races and late results."""

from __future__ import annotations

import random
import time
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional

from .coordinator import JobCoordinator
from .errors import LeaseConflict, TerminalJobError
from .limits import ResourceLimits
from .models import JobSpec, Outcome, PodPhase
from .oracle import verify_runtime
from .timing import Clock


@dataclass
class ChaosReport:
    passed: bool
    summary: Dict[str, Any] = field(default_factory=dict)
    seeds: List[Dict[str, Any]] = field(default_factory=list)
    violations: List[str] = field(default_factory=list)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "passed": self.passed,
            "summary": self.summary,
            "seeds": self.seeds,
            "violations": self.violations,
        }


def _run_seed(seed: int, extra_events: int) -> Dict[str, Any]:
    rng = random.Random(20261212 + seed * 7919)
    started = time.perf_counter()
    coord = JobCoordinator(ResourceLimits.standard(), Clock(0))
    primary_uid = f"chaos-primary-{seed}"
    neighbor_uid = f"chaos-neighbor-{seed}"
    cancel_uid = f"chaos-cancel-{seed}"
    completion_count = rng.randint(4, 10)
    neighbor_count = rng.randint(1, 4)
    cancel_count = rng.randint(2, 4)

    coord.create_job(
        JobSpec(
            uid=primary_uid,
            name=f"chaos-primary-{seed}",
            completions=completion_count,
            parallelism=4,
            max_attempts=3,
        ),
        at_ms=0,
    )
    coord.create_job(
        JobSpec(
            uid=neighbor_uid,
            name=f"chaos-neighbor-{seed}",
            completions=neighbor_count,
            parallelism=neighbor_count,
        ),
        at_ms=0,
    )
    coord.create_job(
        JobSpec(
            uid=cancel_uid,
            name=f"chaos-cancel-{seed}",
            completions=cancel_count,
            parallelism=cancel_count,
            max_attempts=3,
        ),
        at_ms=0,
    )

    clock_time = 0
    observations: List[Dict[str, Any]] = []
    stale_winners: List[Dict[str, Any]] = []
    job_durations: List[int] = []

    def advance(delta: int) -> int:
        nonlocal clock_time
        clock_time += max(1, int(delta))
        return clock_time

    # Unaffected neighbor job completes independently throughout the campaign.
    for index in range(neighbor_count):
        launch_at = advance(rng.randint(10, 40))
        pod = coord.launch_pod(
            neighbor_uid,
            index,
            pod_uid=f"chaos-neighbor-{seed}-{index}",
            node=f"node-neighbor-{index}",
            at_ms=launch_at,
        )
        receipt = coord.perform_external_write(
            pod.pod_uid, digest=f"chaos-neighbor-{seed}-effect-{index}", at_ms=launch_at + 5
        )
        done_at = advance(rng.randint(10, 40))
        coord.report_pod_phase(pod.pod_uid, PodPhase.SUCCEEDED, at_ms=done_at)
        decision = coord.submit_completion(
            neighbor_uid,
            index,
            pod.pod_uid,
            Outcome.SUCCEEDED,
            digest=receipt.effect.digest,
            effect_key=receipt.effect.key,
            at_ms=done_at,
        )
        if decision.get("action") != "index-confirmed":
            raise AssertionError(f"neighbor seed {seed} index {index}: {decision}")
    neighbor_final_at = advance(20)
    coord.reconcile_finalizer(neighbor_uid, at_ms=neighbor_final_at)
    neighbor_job = coord.jobs.get(neighbor_uid)
    job_durations.append(
        (neighbor_job.completed_at_ms or neighbor_final_at)
        - neighbor_job.created_at_ms
    )

    # Primary indexes exercise each major failure class.
    for index in range(completion_count):
        mode = rng.randrange(5)
        digest = f"chaos-{seed}-primary-effect-{index}"
        launch_at = advance(rng.randint(20, 70))
        node = f"node-{rng.randrange(4)}"
        pod = coord.launch_pod(
            primary_uid,
            index,
            pod_uid=f"chaos-p{seed}-i{index}-a",
            node=node,
            at_ms=launch_at,
        )
        write_at = launch_at + 5
        receipt = coord.perform_external_write(
            pod.pod_uid, digest=digest, at_ms=write_at
        )

        if mode == 0:
            done_at = advance(rng.randint(20, 90))
            coord.report_pod_phase(pod.pod_uid, PodPhase.SUCCEEDED, at_ms=done_at)
            decision = coord.submit_completion(
                primary_uid,
                index,
                pod.pod_uid,
                Outcome.SUCCEEDED,
                digest=receipt.effect.digest,
                effect_key=receipt.effect.key,
                at_ms=done_at,
            )
            assert decision["action"] == "index-confirmed"
            observations.append(
                {
                    "name": f"seed{seed}-index{index}-normal",
                    "faultAtMs": launch_at,
                    "convergedAtMs": done_at,
                    "deadlineMs": 5000,
                }
            )

        elif mode == 1:
            fail_at = advance(rng.randint(10, 50))
            coord.report_pod_phase(pod.pod_uid, PodPhase.FAILED, at_ms=fail_at)
            failed_decision = coord.submit_completion(
                primary_uid, index, pod.pod_uid, Outcome.FAILED, at_ms=fail_at
            )
            assert failed_decision["action"] == "failed-attempt-retry-scheduled"
            retry_at = advance(rng.randint(120, 320))
            replacement = coord.launch_pod(
                primary_uid,
                index,
                pod_uid=f"chaos-p{seed}-i{index}-b",
                node="node-healthy",
                at_ms=retry_at,
            )
            retry_receipt = coord.perform_external_write(
                replacement.pod_uid, digest=digest, at_ms=retry_at + 5
            )
            done_at = advance(rng.randint(20, 80))
            coord.report_pod_phase(
                replacement.pod_uid, PodPhase.SUCCEEDED, at_ms=done_at
            )
            decision = coord.submit_completion(
                primary_uid,
                index,
                replacement.pod_uid,
                Outcome.SUCCEEDED,
                digest=retry_receipt.effect.digest,
                effect_key=retry_receipt.effect.key,
                at_ms=done_at,
            )
            assert decision["action"] == "index-confirmed"
            observations.append(
                {
                    "name": f"seed{seed}-index{index}-failed-retry",
                    "faultAtMs": fail_at,
                    "convergedAtMs": done_at,
                    "deadlineMs": 5000,
                    "latencyMs": done_at - fail_at,
                }
            )

        elif mode == 2:
            unknown_at = advance(rng.randint(10, 40))
            unknown_decision = coord.submit_completion(
                primary_uid,
                index,
                pod.pod_uid,
                Outcome.UNKNOWN,
                digest=receipt.effect.digest,
                effect_key=receipt.effect.key,
                at_ms=unknown_at,
            )
            assert unknown_decision["action"] == "uncertain-result-reconcile-queued"
            reconcile_at = advance(rng.randint(180, 360))
            coord.reconcile_due(at_ms=reconcile_at)
            job = coord.jobs.get(primary_uid)
            assert index in job.confirmed
            observations.append(
                {
                    "name": f"seed{seed}-index{index}-unknown",
                    "faultAtMs": unknown_at,
                    "convergedAtMs": reconcile_at,
                    "deadlineMs": 5000,
                    "latencyMs": reconcile_at - unknown_at,
                }
            )

        elif mode == 3:
            fault_at = advance(rng.randint(20, 60))
            coord.fail_node(pod.node, at_ms=fault_at)
            restart_at = advance(rng.randint(80, 180))
            coord.restart_controller(at_ms=restart_at, reason=f"chaos-seed-{seed}")
            replacement_at = advance(rng.randint(120, 260))
            replacement = coord.launch_pod(
                primary_uid,
                index,
                pod_uid=f"chaos-p{seed}-i{index}-node-new",
                node="node-healthy",
                at_ms=replacement_at,
            )
            replacement_receipt = coord.perform_external_write(
                replacement.pod_uid, digest=digest, at_ms=replacement_at + 5
            )
            assert replacement_receipt.dedup_hit or replacement_receipt.created
            done_at = advance(rng.randint(20, 70))
            coord.report_pod_phase(
                replacement.pod_uid, PodPhase.SUCCEEDED, at_ms=done_at
            )
            decision = coord.submit_completion(
                primary_uid,
                index,
                replacement.pod_uid,
                Outcome.SUCCEEDED,
                digest=replacement_receipt.effect.digest,
                effect_key=replacement_receipt.effect.key,
                at_ms=done_at,
            )
            assert decision["action"] == "index-confirmed"
            observations.append(
                {
                    "name": f"seed{seed}-index{index}-node-restart",
                    "faultAtMs": fault_at,
                    "convergedAtMs": done_at,
                    "deadlineMs": 5000,
                    "latencyMs": done_at - fault_at,
                }
            )

        else:
            fault_at = advance(rng.randint(20, 50))
            coord.fail_node(pod.node, at_ms=fault_at)
            restart_at = advance(rng.randint(80, 150))
            coord.restart_controller(at_ms=restart_at, reason=f"chaos-duplicate-{seed}")
            winner_at = advance(rng.randint(180, 320))
            winner = coord.launch_pod(
                primary_uid,
                index,
                pod_uid=f"chaos-p{seed}-i{index}-winner",
                node="node-healthy",
                at_ms=winner_at,
            )
            winner_receipt = coord.perform_external_write(
                winner.pod_uid, digest=digest, at_ms=winner_at + 5
            )
            done_at = advance(rng.randint(20, 70))
            coord.report_pod_phase(winner.pod_uid, PodPhase.SUCCEEDED, at_ms=done_at)
            decision = coord.submit_completion(
                primary_uid,
                index,
                winner.pod_uid,
                Outcome.SUCCEEDED,
                digest=winner_receipt.effect.digest,
                effect_key=winner_receipt.effect.key,
                at_ms=done_at,
            )
            assert decision["action"] == "index-confirmed"
            stale_winners.append(
                {
                    "jobUid": primary_uid,
                    "index": index,
                    "podUid": pod.pod_uid,
                    "generation": pod.generation,
                    "digest": digest,
                    "effectKey": winner_receipt.effect.key,
                }
            )
            observations.append(
                {
                    "name": f"seed{seed}-index{index}-duplicate-late",
                    "faultAtMs": fault_at,
                    "convergedAtMs": done_at,
                    "deadlineMs": 5000,
                    "latencyMs": done_at - fault_at,
                }
            )

    final_drain_at = advance(120)
    processed = coord.reconcile_due(at_ms=final_drain_at)
    primary_job = coord.jobs.get(primary_uid)
    coord.reconcile_finalizer(primary_uid, at_ms=advance(20))
    job_durations.append(
        (primary_job.completed_at_ms or final_drain_at) - primary_job.created_at_ms
    )

    # Cancellation campaign on an independent Job with a queued retry.
    cancel_start = advance(80)
    cancel_pods: List[Any] = []
    for index in range(cancel_count):
        pod = coord.launch_pod(
            cancel_uid,
            index,
            pod_uid=f"chaos-cancel-{seed}-{index}",
            node=f"node-cancel-{index}",
            at_ms=cancel_start + index * 10,
        )
        cancel_pods.append(pod)
        if index < 2:
            receipt = coord.perform_external_write(
                pod.pod_uid,
                digest=f"chaos-cancel-{seed}-effect-{index}",
                at_ms=cancel_start + index * 10 + 5,
            )
            if index == 0:
                coord.report_pod_phase(pod.pod_uid, PodPhase.SUCCEEDED, at_ms=cancel_start + 80)
                decision = coord.submit_completion(
                    cancel_uid,
                    index,
                    pod.pod_uid,
                    Outcome.SUCCEEDED,
                    digest=receipt.effect.digest,
                    effect_key=receipt.effect.key,
                    at_ms=cancel_start + 80,
                )
                assert decision["action"] == "index-confirmed"
        if index == 2 and cancel_count >= 3:
            coord.report_pod_phase(pod.pod_uid, PodPhase.FAILED, at_ms=cancel_start + 40)
            coord.submit_completion(
                cancel_uid, index, pod.pod_uid, Outcome.FAILED, at_ms=cancel_start + 40
            )
    cancel_at = advance(120)
    cancel_result = coord.request_cancel(cancel_uid, at_ms=cancel_at)
    for pod in cancel_pods[1:]:
        if pod.phase == PodPhase.RUNNING:
            coord.report_pod_phase(
                pod.pod_uid, PodPhase.FAILED, at_ms=cancel_at + 20, reason="cancel"
            )
    cancel_finalizer_at = advance(80)
    cancel_finalizer = coord.reconcile_finalizer(cancel_uid, at_ms=cancel_finalizer_at)
    cancel_job = coord.jobs.get(cancel_uid)
    job_durations.append(cancel_finalizer_at - cancel_job.created_at_ms)

    # Extra adversarial steps after terminal convergence.
    restart_wall_max = 0.0
    for step in range(extra_events):
        step_at = advance(rng.randint(5, 60))
        action = rng.randrange(5)
        if action == 0:
            restart_report = coord.restart_controller(
                at_ms=step_at, reason=f"chaos-extra-restart-{step}"
            )
            restart_wall_max = max(restart_wall_max, float(restart_report["wallMs"]))
        elif action == 1 and stale_winners:
            stale = rng.choice(stale_winners)
            coord.submit_completion(
                stale["jobUid"],
                stale["index"],
                stale["podUid"],
                Outcome.SUCCEEDED,
                digest=stale["digest"],
                effect_key=stale["effectKey"],
                generation=1,
                at_ms=step_at,
            )
        elif action == 2:
            try:
                coord.launch_pod(
                    primary_uid,
                    rng.randrange(completion_count),
                    pod_uid=f"chaos-extra-duplicate-{seed}-{step}",
                    at_ms=step_at,
                )
            except (LeaseConflict, TerminalJobError):
                pass
        elif action == 3:
            coord.reconcile_due(at_ms=step_at)
        else:
            coord.fail_node(f"chaos-random-node-{rng.randrange(5)}", at_ms=step_at)

    coord.recover(at_ms=clock_time + 1)
    coord.reconcile_finalizers(at_ms=clock_time + 2)
    oracle = verify_runtime(coord, recovery_observations=observations)
    elapsed_wall = time.perf_counter() - started
    max_job_duration_ms = max(job_durations)
    return {
        "seed": seed,
        "passed": oracle.passed
        and cancel_result.get("cancelled") is True
        and cancel_job.phase.value == "Cancelled"
        and cancel_finalizer.get("removed") is True,
        "violations": oracle.violations[:30],
        "checkCount": len(oracle.checks),
        "eventCount": len(coord.events),
        "operations": len(coord.events),
        "confirmedIndexes": oracle.metrics["confirmedIndexes"],
        "backendWrites": oracle.metrics["backendExternalWrites"],
        "dedupHits": oracle.metrics["effectDedupHits"],
        "maxRecoveryLatencyMs": oracle.metrics["maxRecoveryLatencyMs"],
        "maxJobDurationMs": max_job_duration_ms,
        "maxRestartWallMs": round(restart_wall_max, 4),
        "wallMs": round(elapsed_wall * 1000, 3),
        "processedFinalDrainTasks": processed,
    }


def run_chaos_campaign(seeds: int = 8, events: int = 120) -> ChaosReport:
    seed_results = [_run_seed(seed, events) for seed in range(seeds)]
    violations: List[str] = []
    for result in seed_results:
        for violation in result["violations"]:
            violations.append(f"seed-{result['seed']}: {violation}")
    summary = {
        "seeds": seeds,
        "eventsPerSeed": events,
        "totalOperations": sum(result["operations"] for result in seed_results),
        "totalChecks": sum(result["checkCount"] for result in seed_results),
        "passedSeeds": sum(1 for result in seed_results if result["passed"]),
        "violationCount": len(violations),
        "maxJobDurationMs": max(
            (result["maxJobDurationMs"] for result in seed_results), default=0
        ),
        "maxRecoveryLatencyMs": max(
            (result["maxRecoveryLatencyMs"] for result in seed_results), default=0
        ),
        "maxRecoveryWallMs": max(
            (result["maxRestartWallMs"] for result in seed_results), default=0.0
        ),
        "totalWallMs": round(sum(result["wallMs"] for result in seed_results), 3),
    }
    return ChaosReport(
        passed=summary["violationCount"] == 0
        and summary["passedSeeds"] == seeds,
        summary=summary,
        seeds=seed_results,
        violations=violations[:200],
    )
