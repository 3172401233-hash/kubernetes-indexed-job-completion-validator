"""Safe Indexed Job coordinator with generation fencing and bounded state."""

from __future__ import annotations

import hashlib
import threading
import time
from typing import Any, Dict, List, Optional, Tuple

from .bounded import AccountedMap, BoundedQueue, BoundedRing
from .errors import (
    FenceViolation,
    InvalidJobSpecError,
    LeaseConflict,
    TerminalJobError,
    UnknownEntityError,
)
from .ledger import ExternalEffectLedger
from .limits import ResourceLimits
from .models import (
    CheckResult,
    ConfirmedIndex,
    FinalizerRecord,
    FinalizerState,
    IndexRecord,
    IndexPhase,
    JobPhase,
    JobRecord,
    JobSpec,
    Lease,
    Outcome,
    PodPhase,
    PodRecord,
    ResultSubmission,
    TaskKind,
    WaitingTask,
)
from .timing import Clock, wall_elapsed


def digest_text(value: Any) -> str:
    return hashlib.sha256(str(value).encode("utf-8")).hexdigest()


class JobCoordinator:
    """A deterministic reference controller for Indexed completion semantics."""

    def __init__(
        self,
        limits: Optional[ResourceLimits] = None,
        clock: Optional[Clock] = None,
        ledger: Optional[ExternalEffectLedger] = None,
    ) -> None:
        self.limits = limits or ResourceLimits.standard()
        self.clock = clock or Clock()
        self.ledger = ledger or ExternalEffectLedger(self.limits)
        self.jobs = AccountedMap(
            "jobs", self.limits.max_jobs, self.limits.job_bytes
        )
        self.pending_indexes = AccountedMap(
            "pending_indexes",
            self.limits.max_pending_indexes,
            self.limits.pending_index_bytes,
        )
        self.pods = AccountedMap(
            "pods", self.limits.max_pods, self.limits.pod_bytes
        )
        self.pod_results = AccountedMap(
            "pod_results",
            self.limits.max_pod_results,
            self.limits.pod_result_bytes,
        )
        self.finalizers = AccountedMap(
            "finalizers",
            self.limits.max_finalizers,
            self.limits.finalizer_bytes,
        )
        self.waiting_tasks = BoundedQueue(
            "waiting_tasks",
            self.limits.max_waiting_tasks,
            self.limits.waiting_task_bytes,
        )
        self.events = BoundedRing(
            "trace_events",
            self.limits.max_trace_events,
            self.limits.trace_bytes,
        )
        self.controller_incarnation = 1
        self.node_epochs: Dict[str, int] = {}
        self.fenced_nodes = set()
        self._sequence = 0
        self._lock = threading.RLock()

    @staticmethod
    def index_key(job_uid: str, index: int) -> str:
        return f"{job_uid}:index:{index}"

    def _new_id(self, prefix: str) -> str:
        self._sequence += 1
        return f"{prefix}-{self._sequence:06d}"

    def _at(self, at_ms: Optional[int]) -> int:
        if at_ms is not None:
            self.clock.set(at_ms)
        return self.clock.now_ms

    def _log(self, event_type: str, **payload: Any) -> Dict[str, Any]:
        self._sequence += 1
        event = {
            "seq": self._sequence,
            "atMs": self.clock.now_ms,
            "type": event_type,
        }
        event.update(payload)
        self.events.append(event)
        return event

    def _require_job(self, job_uid: str) -> JobRecord:
        job = self.jobs.get(job_uid)
        if job is None:
            raise UnknownEntityError(f"job {job_uid!r} was not found")
        return job

    def create_job(self, spec: JobSpec, at_ms: Optional[int] = None) -> JobRecord:
        with self._lock:
            now = self._at(at_ms)
            if spec.uid in self.jobs:
                raise InvalidJobSpecError(f"job {spec.uid!r} already exists")
            job = JobRecord(
                spec=spec,
                controller_incarnation=self.controller_incarnation,
                created_at_ms=now,
                updated_at_ms=now,
                finalizer_key=spec.key,
            )
            self.jobs.put(spec.uid, job)
            finalizer = FinalizerRecord(
                key=spec.key,
                job_uid=spec.uid,
                namespace=spec.namespace,
                name=spec.name,
                finalizer=job.finalizer_name,
                added_at_ms=now,
                removal_due_ms=now + spec.recovery_deadline_ms,
            )
            self.finalizers.put(spec.key, finalizer)

            created_keys: List[str] = []
            try:
                for index in range(spec.completions):
                    key = self.index_key(spec.uid, index)
                    record = IndexRecord(
                        job_uid=spec.uid, index=index, updated_at_ms=now
                    )
                    self.pending_indexes.put(key, record)
                    created_keys.append(key)
                task = WaitingTask(
                    task_id=self._new_id("wait"),
                    kind=TaskKind.JOB_RECONCILE,
                    key=f"job:{spec.uid}",
                    job_uid=spec.uid,
                    enqueued_at_ms=now,
                    run_at_ms=now,
                    deadline_ms=now + spec.recovery_deadline_ms,
                )
                self.waiting_tasks.put(task)
            except Exception:
                for key in created_keys:
                    self.pending_indexes.pop(key, None)
                self.finalizers.pop(spec.key, None)
                self.jobs.pop(spec.uid, None)
                raise

            self._log(
                "job_created",
                jobUid=spec.uid,
                name=spec.name,
                namespace=spec.namespace,
                completions=spec.completions,
                finalizer=job.finalizer_name,
            )
            self._log(
                "finalizer_added",
                jobUid=spec.uid,
                finalizerKey=spec.key,
                finalizer=job.finalizer_name,
            )
            self._log(
                "indexes_registered",
                jobUid=spec.uid,
                count=spec.completions,
            )
            return job

    def launch_pod(
        self,
        job_uid: str,
        index: int,
        pod_uid: Optional[str] = None,
        name: Optional[str] = None,
        node: str = "node-1",
        at_ms: Optional[int] = None,
        generation: Optional[int] = None,
    ) -> PodRecord:
        with self._lock:
            now = self._at(at_ms)
            job = self._require_job(job_uid)
            if job.phase in (JobPhase.COMPLETE, JobPhase.CANCELLED, JobPhase.FAILED):
                raise TerminalJobError(
                    f"job {job_uid} is terminal {job.phase.value}; cannot launch index {index}"
                )
            if job.cancellation_requested or job.phase == JobPhase.CANCELLING:
                raise TerminalJobError(
                    f"job {job_uid} is cancelling; cannot launch index {index}"
                )

            key = self.index_key(job_uid, index)
            record = self.pending_indexes.get(key)
            if record is None:
                if index in job.confirmed:
                    raise TerminalJobError(
                        f"index {index} of job {job_uid} is already confirmed"
                    )
                raise UnknownEntityError(
                    f"pending index {index} for job {job_uid} was not found"
                )

            if record.active_lease is not None and record.active_lease.active:
                self._log(
                    "duplicate_claim_rejected",
                    jobUid=job_uid,
                    index=index,
                    requestedPodUid=pod_uid or f"requested-index-{index}",
                    currentLeaseId=record.active_lease.lease_id,
                    currentPodUid=record.active_lease.pod_uid,
                    currentGeneration=record.active_lease.generation,
                )
                raise LeaseConflict(
                    f"index {index} of job {job_uid} already has active lease "
                    f"{record.active_lease.lease_id} for pod "
                    f"{record.active_lease.pod_uid}"
                )

            next_generation = (
                int(generation) if generation is not None else record.generation + 1
            )
            effective_pod_uid = pod_uid or (
                f"pod-{job.spec.name}-index-{index}-g{next_generation}"
            )
            effective_name = name or effective_pod_uid
            if effective_pod_uid in self.pods:
                raise InvalidJobSpecError(
                    f"pod uid {effective_pod_uid!r} already exists"
                )

            lease_id = f"lease-{job_uid}-index-{index}-g{next_generation}"
            pod = PodRecord(
                pod_uid=effective_pod_uid,
                name=effective_name,
                namespace=job.spec.namespace,
                job_uid=job_uid,
                index=index,
                generation=next_generation,
                node=node,
                phase=PodPhase.RUNNING,
                controller_incarnation=self.controller_incarnation,
                lease_id=lease_id,
                created_at_ms=now,
                started_at_ms=now,
            )
            self.pods.put(pod.pod_uid, pod)
            lease = Lease(
                lease_id=lease_id,
                job_uid=job_uid,
                index=index,
                generation=next_generation,
                pod_uid=pod.pod_uid,
                pod_name=pod.name,
                node=node,
                controller_incarnation=self.controller_incarnation,
                claimed_at_ms=now,
                active=True,
            )
            record.generation = next_generation
            record.attempts += 1
            record.phase = IndexPhase.RUNNING
            record.active_lease = lease
            record.last_pod_uid = pod.pod_uid
            record.retry_at_ms = None
            record.updated_at_ms = now
            record.last_error = None
            self.pending_indexes.put(key, record)
            self._log(
                "lease_granted",
                jobUid=job_uid,
                index=index,
                leaseId=lease_id,
                generation=next_generation,
                podUid=pod.pod_uid,
                node=node,
                controllerIncarnation=self.controller_incarnation,
            )
            return pod

    def perform_external_write(
        self,
        pod_uid: str,
        digest: Optional[str] = None,
        payload: Any = None,
        at_ms: Optional[int] = None,
    ):
        with self._lock:
            now = self._at(at_ms)
            pod = self.pods.get(pod_uid)
            if pod is None:
                raise UnknownEntityError(f"pod {pod_uid!r} was not found")
            job = self._require_job(pod.job_uid)
            key = self.index_key(pod.job_uid, pod.index)
            record = self.pending_indexes.get(key)
            lease = record.active_lease if record is not None else None
            if (
                record is None
                or lease is None
                or not lease.active
                or lease.pod_uid != pod.pod_uid
                or lease.generation != pod.generation
                or lease.lease_id != pod.lease_id
                or pod.fenced
            ):
                self._log(
                    "external_write_fenced",
                    jobUid=pod.job_uid,
                    index=pod.index,
                    podUid=pod_uid,
                    generation=pod.generation,
                )
                raise FenceViolation(
                    f"external write from stale or unleased pod {pod_uid} is fenced"
                )

            effect_key = ExternalEffectLedger.stable_key(pod.job_uid, pod.index)
            effect_digest = digest or digest_text(
                payload if payload is not None else f"{pod.job_uid}:{pod.index}"
            )
            receipt = self.ledger.apply(
                effect_key,
                job_uid=pod.job_uid,
                index=pod.index,
                digest=effect_digest,
                writer_pod_uid=pod.pod_uid,
                writer_generation=pod.generation,
                committed_at_ms=now,
            )
            self._log(
                receipt.effect.key and "external_effect_committed" or "external_effect_committed",
                jobUid=pod.job_uid,
                index=pod.index,
                effectKey=effect_key,
                digest=effect_digest,
                podUid=pod_uid,
                generation=pod.generation,
                created=receipt.created,
                dedupHit=receipt.dedup_hit,
                backendWrites=receipt.backend_writes,
            )
            return receipt

    def report_pod_phase(
        self,
        pod_uid: str,
        phase: PodPhase | str,
        at_ms: Optional[int] = None,
        reason: Optional[str] = None,
        finished_at_ms: Optional[int] = None,
    ) -> PodRecord:
        with self._lock:
            now = self._at(at_ms)
            pod = self.pods.get(pod_uid)
            if pod is None:
                raise UnknownEntityError(f"pod {pod_uid!r} was not found")
            new_phase = PodPhase(phase)
            pod.phase = new_phase
            pod.reason = reason
            if new_phase in (PodPhase.SUCCEEDED, PodPhase.FAILED) and pod.finished_at_ms is None:
                pod.finished_at_ms = finished_at_ms if finished_at_ms is not None else now
            self.pods.put(pod.pod_uid, pod)
            self._log(
                "pod_phase_reported",
                podUid=pod_uid,
                jobUid=pod.job_uid,
                index=pod.index,
                phase=new_phase.value,
                generation=pod.generation,
            )
            return pod

    def submit_completion(
        self,
        job_uid: str,
        index: int,
        pod_uid: str,
        outcome: Outcome | str = Outcome.SUCCEEDED,
        digest: Optional[str] = None,
        effect_key: Optional[str] = None,
        generation: Optional[int] = None,
        at_ms: Optional[int] = None,
    ) -> Dict[str, Any]:
        with self._lock:
            now = self._at(at_ms)
            pod = self.pods.get(pod_uid)
            effective_generation = (
                int(generation)
                if generation is not None
                else (pod.generation if pod is not None else 0)
            )
            result_outcome = Outcome(outcome)
            result_digest = digest or digest_text(
                f"{job_uid}:{index}:{pod_uid}:{result_outcome.value}:{effective_generation}"
            )
            result = ResultSubmission(
                result_id=self._new_id("result"),
                job_uid=job_uid,
                index=index,
                pod_uid=pod_uid,
                generation=effective_generation,
                outcome=result_outcome,
                digest=result_digest,
                effect_key=effect_key,
                submitted_at_ms=now,
                controller_incarnation=self.controller_incarnation,
            )
            self.pod_results.put(result.result_id, result)
            decision = self._process_result(result)
            result.accepted = bool(decision.get("accepted"))
            result.action = decision.get("action", result.action)
            result.reject_reason = decision.get("reason")
            self.pod_results.put(result.result_id, result)
            self._log(
                "completion_submitted",
                resultId=result.result_id,
                jobUid=job_uid,
                index=index,
                podUid=pod_uid,
                generation=effective_generation,
                outcome=result_outcome.value,
                accepted=result.accepted,
                action=result.action,
                reason=result.reject_reason,
            )
            decision["resultId"] = result.result_id
            return decision

    def _process_result(self, result: ResultSubmission) -> Dict[str, Any]:
        job = self.jobs.get(result.job_uid)
        if job is None:
            return {"accepted": False, "action": "unknown-job", "reason": "UNKNOWN_JOB"}

        if job.phase == JobPhase.COMPLETE:
            confirmed = job.confirmed.get(result.index)
            same_winner = confirmed is not None and (
                confirmed.result_id == result.result_id
                or (
                    confirmed.pod_uid == result.pod_uid
                    and confirmed.generation == result.generation
                )
            )
            if same_winner:
                self._log(
                    "idempotent_duplicate_after_complete",
                    jobUid=job.uid,
                    index=result.index,
                    podUid=result.pod_uid,
                    generation=result.generation,
                    resultId=result.result_id,
                )
                return {
                    "accepted": True,
                    "action": "idempotent-duplicate-after-complete",
                }
            if confirmed is not None and confirmed.effect_key == result.effect_key:
                self._log(
                    "stale_attempt_same_effect_key_fenced",
                    jobUid=job.uid,
                    index=result.index,
                    podUid=result.pod_uid,
                    generation=result.generation,
                    confirmedPodUid=confirmed.pod_uid,
                    confirmedGeneration=confirmed.generation,
                )
            self._log(
                "late_result_fenced",
                jobUid=job.uid,
                index=result.index,
                podUid=result.pod_uid,
                generation=result.generation,
                confirmedGeneration=(
                    confirmed.generation if confirmed is not None else None
                ),
            )
            return {
                "accepted": False,
                "action": "late-result-fenced",
                "reason": "JOB_COMPLETE_GENERATION_FENCE",
            }

        if job.cancellation_requested or job.phase == JobPhase.CANCELLING:
            return {
                "accepted": False,
                "action": "result-rejected-during-cancellation",
                "reason": "JOB_CANCELLING",
            }

        key = self.index_key(result.job_uid, result.index)
        record = self.pending_indexes.get(key)
        if record is None:
            confirmed = job.confirmed.get(result.index)
            if confirmed is not None:
                return {
                    "accepted": True,
                    "action": "idempotent-duplicate",
                }
            return {
                "accepted": False,
                "action": "missing-pending-index",
                "reason": "INDEX_NOT_PENDING",
            }

        lease = record.active_lease
        identity_valid = (
            lease is not None
            and lease.active
            and record.last_pod_uid == result.pod_uid
            and record.generation == result.generation
            and lease.pod_uid == result.pod_uid
            and lease.generation == result.generation
        )
        if not identity_valid:
            self._log(
                "result_generation_fenced",
                jobUid=result.job_uid,
                index=result.index,
                submittedPod=result.pod_uid,
                submittedGeneration=result.generation,
                currentPod=record.last_pod_uid,
                currentGeneration=record.generation,
            )
            return {
                "accepted": False,
                "action": "result-fenced",
                "reason": "GENERATION_MISMATCH",
            }

        record.last_result_id = result.result_id
        if result.outcome == Outcome.FAILED:
            backoff_ms = min(100 * (2 ** max(0, record.attempts - 1)), 1000)
            now = result.submitted_at_ms
            self._end_lease(record, "attempt-failed", now)
            record.phase = IndexPhase.PENDING
            record.active_lease = None
            record.retry_at_ms = now + backoff_ms
            record.last_error = "pod reported Failed"
            record.updated_at_ms = now
            self.pending_indexes.put(key, record)
            self.waiting_tasks.put(
                WaitingTask(
                    task_id=self._new_id("wait"),
                    kind=TaskKind.RETRY_BACKOFF,
                    key=f"retry:{key}",
                    job_uid=job.uid,
                    index=result.index,
                    enqueued_at_ms=now,
                    run_at_ms=record.retry_at_ms,
                    deadline_ms=now + job.spec.recovery_deadline_ms,
                )
            )
            self._log(
                "failed_attempt_did_not_consume_index",
                jobUid=job.uid,
                index=result.index,
                generation=result.generation,
                attempts=record.attempts,
                retryAtMs=record.retry_at_ms,
            )
            if record.attempts >= job.spec.max_attempts:
                record.phase = IndexPhase.FAILED
                self.pending_indexes.put(key, record)
                job.phase = JobPhase.FAILED
                job.updated_at_ms = now
                job.resource_version += 1
                job.condition_message = (
                    f"index {result.index} exhausted {job.spec.max_attempts} attempts"
                )
                self._log("job_failed", jobUid=job.uid, index=result.index)
            return {
                "accepted": True,
                "action": "failed-attempt-retry-scheduled",
                "retryAtMs": record.retry_at_ms,
            }

        if result.outcome == Outcome.UNKNOWN:
            record.phase = IndexPhase.UNCERTAIN
            record.last_error = "completion outcome unknown"
            record.updated_at_ms = result.submitted_at_ms
            self.pending_indexes.put(key, record)
            self.waiting_tasks.put(
                WaitingTask(
                    task_id=self._new_id("wait"),
                    kind=TaskKind.RESULT_RECONCILE,
                    key=f"reconcile-result:{key}",
                    job_uid=job.uid,
                    index=result.index,
                    enqueued_at_ms=result.submitted_at_ms,
                    run_at_ms=result.submitted_at_ms + 200,
                    deadline_ms=result.submitted_at_ms + job.spec.recovery_deadline_ms,
                )
            )
            self._log(
                "uncertain_result_queued",
                jobUid=job.uid,
                index=result.index,
                resultId=result.result_id,
            )
            return {"accepted": True, "action": "uncertain-result-reconcile-queued"}

        effect = None
        if job.spec.external_effect_required:
            if not result.effect_key:
                record.phase = IndexPhase.UNCERTAIN
                record.last_error = "successful result without effect key"
                self.pending_indexes.put(key, record)
                return {
                    "accepted": True,
                    "action": "success-without-effect-queued",
                }
            effect = self.ledger.get(result.effect_key)
            if effect is None or effect.digest != result.digest:
                record.phase = IndexPhase.UNCERTAIN
                record.last_error = "effect ledger not yet confirmed"
                self.pending_indexes.put(key, record)
                return {
                    "accepted": True,
                    "action": "effect-unavailable-reconcile-queued",
                }

        self._confirm_index(job, record, result, effect, result.submitted_at_ms)
        return {"accepted": True, "action": "index-confirmed"}

    def _end_lease(self, record: IndexRecord, reason: str, now_ms: int) -> None:
        lease = record.active_lease
        if lease is None:
            return
        lease.active = False
        lease.ended_at_ms = now_ms
        lease.end_reason = reason
        self._log(
            "lease_ended",
            jobUid=lease.job_uid,
            index=lease.index,
            leaseId=lease.lease_id,
            generation=lease.generation,
            podUid=lease.pod_uid,
            reason=reason,
        )

    def _confirm_index(
        self,
        job: JobRecord,
        record: IndexRecord,
        result: ResultSubmission,
        effect: Optional[Any],
        now_ms: int,
    ) -> ConfirmedIndex:
        confirmed = ConfirmedIndex(
            index=record.index,
            result_id=result.result_id,
            pod_uid=result.pod_uid,
            generation=result.generation,
            effect_key=result.effect_key,
            digest=result.digest,
            confirmed_at_ms=now_ms,
        )
        pod = self.pods.get(result.pod_uid)
        if pod is not None and pod.phase != PodPhase.SUCCEEDED:
            pod.phase = PodPhase.SUCCEEDED
            pod.finished_at_ms = now_ms
            self.pods.put(pod.pod_uid, pod)

        self._end_lease(record, "index-confirmed", now_ms)
        job.confirmed[record.index] = confirmed
        job.updated_at_ms = now_ms
        job.resource_version += 1
        self.pending_indexes.pop(self.index_key(job.uid, record.index))
        self.waiting_tasks.remove_if(
            lambda task: task.job_uid == job.uid
            and task.index == record.index
            and task.kind in (TaskKind.RETRY_BACKOFF, TaskKind.RESULT_RECONCILE)
        )
        self._log(
            "index_confirmed",
            jobUid=job.uid,
            index=record.index,
            resultId=confirmed.result_id,
            podUid=confirmed.pod_uid,
            generation=confirmed.generation,
            effectKey=confirmed.effect_key,
            confirmedCount=len(job.confirmed),
            completions=job.spec.completions,
        )
        if job.all_indexes_confirmed():
            self._complete_job(job, now_ms)
        return confirmed

    def _complete_job(self, job: JobRecord, now_ms: int) -> None:
        if job.phase == JobPhase.COMPLETE:
            return
        job.phase = JobPhase.COMPLETE
        job.completed_at_ms = now_ms
        job.updated_at_ms = now_ms
        job.resource_version += 1
        job.condition_message = "All completion indexes have confirmed final results"
        self._log(
            "job_complete",
            jobUid=job.uid,
            name=job.spec.name,
            completions=job.spec.completions,
            resourceVersion=job.resource_version,
        )
        self.waiting_tasks.put(
            WaitingTask(
                task_id=self._new_id("wait"),
                kind=TaskKind.FINALIZER_CLEANUP,
                key=f"finalizer:{job.finalizer_key}",
                job_uid=job.uid,
                enqueued_at_ms=now_ms,
                run_at_ms=now_ms + 50,
                deadline_ms=now_ms + job.spec.recovery_deadline_ms,
            )
        )

    def reconcile_uncertain(
        self, job_uid: str, index: Optional[int] = None, at_ms: Optional[int] = None
    ) -> int:
        with self._lock:
            now = self._at(at_ms)
            job = self._require_job(job_uid)
            recovered = 0
            for key, record in list(self.pending_indexes.items()):
                if record.job_uid != job_uid or record.phase != IndexPhase.UNCERTAIN:
                    continue
                if index is not None and record.index != index:
                    continue
                result = self.pod_results.get(record.last_result_id) if record.last_result_id else None
                effect = self.ledger.get(result.effect_key) if result is not None and result.effect_key else None
                if result is not None and effect is not None and effect.digest == result.digest:
                    result.outcome = Outcome.SUCCEEDED
                    result.accepted = True
                    result.action = "recovered-from-effect-ledger"
                    result.reject_reason = None
                    self.pod_results.put(result.result_id, result)
                    self._confirm_index(job, record, result, effect, now)
                    recovered += 1
                else:
                    record.updated_at_ms = now
                    self.pending_indexes.put(key, record)
                    self.waiting_tasks.put(
                        WaitingTask(
                            task_id=self._new_id("wait"),
                            kind=TaskKind.RESULT_RECONCILE,
                            key=f"reconcile-result:{key}:retry",
                            job_uid=job_uid,
                            index=record.index,
                            enqueued_at_ms=now,
                            run_at_ms=now + 100,
                            deadline_ms=now + job.spec.recovery_deadline_ms,
                        )
                    )
            return recovered

    def recover_completed_pods(self, at_ms: Optional[int] = None) -> int:
        with self._lock:
            now = self._at(at_ms)
            recovered = 0
            for pod in list(self.pods.values()):
                if pod.phase != PodPhase.SUCCEEDED:
                    continue
                job = self.jobs.get(pod.job_uid)
                if job is None or job.phase not in (JobPhase.ACTIVE, JobPhase.CANCELLING):
                    continue
                if pod.index in job.confirmed:
                    continue
                key = self.index_key(pod.job_uid, pod.index)
                record = self.pending_indexes.get(key)
                if record is None or record.generation != pod.generation:
                    continue
                effect_key = ExternalEffectLedger.stable_key(pod.job_uid, pod.index)
                effect = self.ledger.get(effect_key)
                if effect is None:
                    continue
                result_id = f"result-recovered-{pod.pod_uid}"
                result = self.pod_results.get(result_id)
                if result is None:
                    result = ResultSubmission(
                        result_id=result_id,
                        job_uid=pod.job_uid,
                        index=pod.index,
                        pod_uid=pod.pod_uid,
                        generation=pod.generation,
                        outcome=Outcome.SUCCEEDED,
                        digest=effect.digest,
                        effect_key=effect.key,
                        submitted_at_ms=pod.finished_at_ms or now,
                        controller_incarnation=self.controller_incarnation,
                        accepted=True,
                        action="recovered-from-pod-status-and-effect-ledger",
                    )
                    self.pod_results.put(result.result_id, result)
                self._confirm_index(job, record, result, effect, now)
                recovered += 1
            return recovered

    def reap_stale_pods(self, job_uid: str, at_ms: Optional[int] = None) -> int:
        with self._lock:
            now = self._at(at_ms)
            reaped = 0
            job = self.jobs.get(job_uid)
            for pod in list(self.pods.values()):
                if pod.job_uid != job_uid:
                    continue
                confirmed = job.confirmed.get(pod.index) if job else None
                stale_generation = confirmed is not None and pod.generation != confirmed.generation
                if not (pod.fenced or stale_generation):
                    continue
                if pod.deletion_timestamp_ms is None:
                    pod.deletion_timestamp_ms = now
                pod.fenced = True
                if pod.phase in (PodPhase.PENDING, PodPhase.RUNNING):
                    pod.phase = PodPhase.UNKNOWN
                if not pod.reason:
                    pod.reason = "stale-generation-or-fenced-node"
                self.pods.put(pod.pod_uid, pod)
                reaped += 1
                self._log(
                    "stale_pod_reaped",
                    jobUid=job_uid,
                    index=pod.index,
                    podUid=pod.pod_uid,
                    generation=pod.generation,
                    confirmedGeneration=(
                        confirmed.generation if confirmed is not None else None
                    ),
                )
            return reaped

    def reconcile_finalizer(
        self, job_uid: str, at_ms: Optional[int] = None
    ) -> Dict[str, Any]:
        with self._lock:
            now = self._at(at_ms)
            job = self._require_job(job_uid)
            key = job.finalizer_key or job.spec.key
            finalizer = self.finalizers.get(key)
            if finalizer is None:
                return {"removed": False, "reason": "finalizer-absent"}

            finalizer.attempts += 1
            pending_records = [
                record
                for _, record in self.pending_indexes.items()
                if record.job_uid == job_uid
            ]
            active_leases = [
                record
                for record in pending_records
                if record.active_lease is not None and record.active_lease.active
            ]
            self.reap_stale_pods(job_uid, now)
            unresolved_pods = [
                pod
                for pod in self.pods.values()
                if pod.job_uid == job_uid
                and pod.phase not in (PodPhase.SUCCEEDED, PodPhase.FAILED)
                and pod.deletion_timestamp_ms is None
            ]

            complete_ready = (
                job.phase == JobPhase.COMPLETE
                and job.all_indexes_confirmed()
                and not active_leases
                and not unresolved_pods
            )
            cancelled_ready = (
                job.phase == JobPhase.CANCELLING
                and not pending_records
                and not active_leases
                and not unresolved_pods
            )
            if complete_ready or cancelled_ready:
                finalizer.state = FinalizerState.REMOVED
                finalizer.removed_at_ms = now
                self.finalizers.pop(key)
                self._log(
                    "finalizer_removed",
                    jobUid=job_uid,
                    finalizerKey=key,
                    reason="all-index-results-confirmed"
                    if complete_ready
                    else "cancellation-cleanup-complete",
                    atMs=now,
                )
                if cancelled_ready:
                    job.phase = JobPhase.CANCELLED
                    job.updated_at_ms = now
                    job.resource_version += 1
                    job.condition_message = "Cancelled after fence and cleanup"
                    self._log("job_cancelled_terminal", jobUid=job_uid)
                return {"removed": True, "phase": job.phase.value}

            finalizer.state = FinalizerState.ACTIVE
            finalizer.last_error = (
                f"pending={len(pending_records)} activeLeases={len(active_leases)} "
                f"unresolvedPods={len(unresolved_pods)}"
            )
            self.finalizers.put(key, finalizer)
            self._log(
                "finalizer_waiting",
                jobUid=job_uid,
                finalizerKey=key,
                pending=len(pending_records),
                activeLeases=len(active_leases),
                unresolvedPods=len(unresolved_pods),
            )
            return {
                "removed": False,
                "reason": finalizer.last_error,
                "pending": len(pending_records),
                "activeLeases": len(active_leases),
                "unresolvedPods": len(unresolved_pods),
            }

    def reconcile_finalizers(self, at_ms: Optional[int] = None) -> List[Dict[str, Any]]:
        with self._lock:
            now = self._at(at_ms)
            return [
                self.reconcile_finalizer(job.uid, now)
                for job in list(self.jobs.values())
            ]

    def reconcile_job(self, job_uid: str, at_ms: Optional[int] = None) -> Dict[str, Any]:
        with self._lock:
            now = self._at(at_ms)
            self.recover_completed_pods(now)
            self.reconcile_uncertain(job_uid, at_ms=now)
            self.reap_stale_pods(job_uid, now)
            finalizer = self.reconcile_finalizer(job_uid, now)
            return {"finalizer": finalizer}

    def reconcile_due(self, at_ms: Optional[int] = None) -> int:
        with self._lock:
            now = self._at(at_ms)
            processed = 0
            while True:
                task = self.waiting_tasks.peek()
                if task is None or task.run_at_ms > now:
                    break
                self.waiting_tasks.pop()
                task.status = "Running"
                task.attempts += 1
                processed += 1
                if task.kind == TaskKind.FINALIZER_CLEANUP:
                    self.reconcile_finalizer(task.job_uid, now)
                elif task.kind == TaskKind.RESULT_RECONCILE:
                    self.reconcile_uncertain(task.job_uid, task.index, now)
                elif task.kind == TaskKind.JOB_RECONCILE:
                    self.reconcile_job(task.job_uid, now)
                else:
                    self._log(
                        "waiting_task_due",
                        taskId=task.task_id,
                        kind=task.kind.value,
                        jobUid=task.job_uid,
                        index=task.index,
                    )
            self.recover(now)
            return processed

    def recover(self, at_ms: Optional[int] = None) -> Dict[str, int]:
        with self._lock:
            now = self._at(at_ms)
            return self._recover_locked(now)

    def _recover_locked(self, now: int) -> Dict[str, int]:
        recovered_pods = self.recover_completed_pods(now)
        recovered_uncertain = 0
        for job in list(self.jobs.values()):
            if job.phase == JobPhase.ACTIVE and job.all_indexes_confirmed():
                self._complete_job(job, now)
            recovered_uncertain += self.reconcile_uncertain(job.uid, at_ms=now)
            self.reap_stale_pods(job.uid, now)
            self.reconcile_finalizer(job.uid, now)
        return {
            "jobs": len(self.jobs),
            "recoveredCompletedPods": recovered_pods,
            "recoveredUncertain": recovered_uncertain,
        }

    def restart_controller(
        self, at_ms: Optional[int] = None, reason: str = "controller-restart"
    ) -> Dict[str, Any]:
        started = time.perf_counter()
        with self._lock:
            now = self._at(at_ms)
            self.controller_incarnation += 1
            self._log(
                "controller_restart",
                incarnation=self.controller_incarnation,
                reason=reason,
            )
            recovery = self._recover_locked(now)
            recovery["wallMs"] = round(wall_elapsed(started), 4)
            recovery["incarnation"] = self.controller_incarnation
            recovery["atMs"] = now
            return recovery

    def fail_node(self, node: str, at_ms: Optional[int] = None) -> Dict[str, Any]:
        with self._lock:
            now = self._at(at_ms)
            epoch = self.node_epochs.get(node, 0) + 1
            self.node_epochs[node] = epoch
            self.fenced_nodes.add(node)
            affected: List[int] = []
            for key, record in list(self.pending_indexes.items()):
                lease = record.active_lease
                if lease is not None and lease.active and lease.node == node:
                    self._end_lease(record, "node-failure", now)
                    record.phase = IndexPhase.PENDING
                    record.active_lease = None
                    record.retry_at_ms = now
                    record.updated_at_ms = now
                    self.pending_indexes.put(key, record)
                    affected.append(record.index)
            for pod in self.pods.values():
                if pod.node == node and not pod.fenced:
                    pod.fenced = True
                    if pod.phase in (PodPhase.PENDING, PodPhase.RUNNING):
                        pod.phase = PodPhase.UNKNOWN
                    pod.reason = "node-failure"
                    self.pods.put(pod.pod_uid, pod)
            self._log(
                "node_failed", node=node, epoch=epoch, affectedIndexes=affected
            )
            return {"node": node, "epoch": epoch, "affectedIndexes": affected}

    def request_cancel(
        self, job_uid: str, at_ms: Optional[int] = None, reason: str = "user-cancel"
    ) -> Dict[str, Any]:
        with self._lock:
            now = self._at(at_ms)
            job = self._require_job(job_uid)
            if job.phase in (JobPhase.COMPLETE, JobPhase.FAILED):
                self._log(
                    "cancel_ignored_terminal",
                    jobUid=job_uid,
                    phase=job.phase.value,
                )
                return {
                    "cancelled": False,
                    "reason": "job-terminal-state-is-immutable",
                    "phase": job.phase.value,
                }
            if job.phase == JobPhase.CANCELLED:
                return {"cancelled": False, "reason": "already-cancelled", "phase": job.phase.value}

            job.cancellation_requested = True
            job.deletion_timestamp_ms = now
            job.phase = JobPhase.CANCELLING
            job.updated_at_ms = now
            job.resource_version += 1
            removed_tasks = self.waiting_tasks.remove_for_job(job_uid)
            cancelled_indexes: List[int] = []
            for key, record in list(self.pending_indexes.items()):
                if record.job_uid != job_uid:
                    continue
                if record.active_lease is not None:
                    self._end_lease(record, "job-cancellation", now)
                cancelled_indexes.append(record.index)
                job.cancelled_indexes.append(record.index)
                self.pending_indexes.pop(key)
            for pod in self.pods.values():
                if pod.job_uid == job_uid and pod.phase in (
                    PodPhase.PENDING,
                    PodPhase.RUNNING,
                    PodPhase.UNKNOWN,
                ):
                    pod.deletion_timestamp_ms = now
                    self.pods.put(pod.pod_uid, pod)
            self.waiting_tasks.put(
                WaitingTask(
                    task_id=self._new_id("wait"),
                    kind=TaskKind.FINALIZER_CLEANUP,
                    key=f"finalizer:{job.finalizer_key}",
                    job_uid=job_uid,
                    enqueued_at_ms=now,
                    run_at_ms=now + 10,
                    deadline_ms=now + job.spec.recovery_deadline_ms,
                )
            )
            self._log(
                "job_cancel_requested",
                jobUid=job_uid,
                reason=reason,
                removedWaitingTasks=removed_tasks,
                cancelledIndexes=cancelled_indexes,
            )
            return {
                "cancelled": True,
                "removedTasks": removed_tasks,
                "cancelledIndexes": cancelled_indexes,
                "phase": job.phase.value,
            }

    def job_signature(self, job_uid: str) -> Dict[str, Any]:
        return self._require_job(job_uid).terminal_signature()

    def all_jobs_terminal(self) -> bool:
        return all(
            job.phase in (JobPhase.COMPLETE, JobPhase.CANCELLED, JobPhase.FAILED)
            for job in self.jobs.values()
        )

    def memory_stats(self) -> Dict[str, Any]:
        return {
            "jobs": self.jobs.stats(),
            "pendingIndexes": self.pending_indexes.stats(),
            "pods": self.pods.stats(),
            "podResults": self.pod_results.stats(),
            "finalizers": self.finalizers.stats(),
            "waitingTasks": self.waiting_tasks.stats(),
            "externalEffects": self.ledger.stats(),
            "traceEvents": self.events.stats(),
        }
