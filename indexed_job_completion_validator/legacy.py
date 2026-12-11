"""Deliberately unsafe Indexed Job controller used as a negative control.

This model is not used by the safe coordinator.  It reproduces the failure
chain from the task so the validator can prove that its oracle and tests can
distinguish the unsafe semantics from the fenced protocol.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Set


@dataclass
class LegacyPod:
    uid: str
    name: str
    job_uid: str
    index: int
    generation: int
    node: str
    phase: str = "Running"
    external_writes: int = 0


@dataclass
class LegacyJob:
    uid: str
    name: str
    completions: int
    phase: str = "Active"
    succeeded_indexes: Set[int] = field(default_factory=set)
    results: Dict[int, Dict[str, Any]] = field(default_factory=dict)
    finalizer: bool = True
    finalizer_removed: bool = False


class NaiveIndexedJobController:
    """A controller with status-before-durability and name-only ownership."""

    def __init__(self) -> None:
        self.jobs: Dict[str, LegacyJob] = {}
        self.pods: Dict[str, LegacyPod] = {}
        self.external_writes: List[Dict[str, Any]] = []
        self.events: List[Dict[str, Any]] = []
        self.restarts = 0
        self.finalizer_wait_pods: Set[str] = set()

    def _event(self, event_type: str, **payload: Any) -> None:
        self.events.append({"type": event_type, **payload})

    def create_job(self, uid: str, name: str, completions: int) -> LegacyJob:
        job = LegacyJob(uid=uid, name=name, completions=completions)
        self.jobs[uid] = job
        self._event("legacy_job_created", jobUid=uid, completions=completions)
        return job

    def launch_pod(
        self,
        job_uid: str,
        index: int,
        pod_uid: str,
        node: str,
        generation: int = 1,
    ) -> LegacyPod:
        job = self.jobs[job_uid]
        pod = LegacyPod(
            uid=pod_uid,
            name=pod_uid,
            job_uid=job_uid,
            index=index,
            generation=generation,
            node=node,
        )
        self.pods[pod_uid] = pod
        self.finalizer_wait_pods.add(pod_uid)
        self._event(
            "legacy_pod_launched",
            jobUid=job_uid,
            index=index,
            podUid=pod_uid,
            generation=generation,
        )
        return pod

    def external_write(self, pod: LegacyPod, payload: str) -> Dict[str, Any]:
        # The naive path keys external work by Pod, not by stable index outcome.
        # Two Pods for one index therefore perform two real backend writes.
        record = {
            "jobUid": pod.job_uid,
            "index": pod.index,
            "podUid": pod.uid,
            "generation": pod.generation,
            "effectKey": f"legacy-write:{pod.job_uid}:{pod.index}:{pod.uid}",
            "payload": payload,
            "backendWrite": 1,
        }
        self.external_writes.append(record)
        pod.external_writes += 1
        self._event("legacy_external_write", **record)
        return record

    def mark_succeeded(
        self,
        pod: LegacyPod,
        result: Optional[Dict[str, Any]] = None,
    ) -> None:
        job = self.jobs[pod.job_uid]
        pod.phase = "Succeeded"
        # Status count is updated before/without a durable result binding.
        job.succeeded_indexes.add(pod.index)
        job.results[pod.index] = result or {
            "resultId": f"legacy-result-{pod.uid}",
            "podUid": pod.uid,
            "generation": pod.generation,
        }
        self._event(
            "legacy_pod_succeeded",
            jobUid=job.uid,
            index=pod.index,
            podUid=pod.uid,
            statusIndexes=sorted(job.succeeded_indexes),
        )

    def crash_and_lose_result_store(self) -> None:
        self.restarts += 1
        for job in self.jobs.values():
            # The controller restart loses the in-memory result map, while the
            # optimistic Job status has already exposed the completed index.
            job.results.clear()
        self._event("legacy_controller_restart_lost_results", restarts=self.restarts)

    def complete_job_if_status_count(self, job: LegacyJob) -> bool:
        if len(job.succeeded_indexes) >= job.completions:
            job.phase = "Complete"
            self._event("legacy_job_complete", jobUid=job.uid)
            return True
        return False

    def submit_late_result(self, pod: LegacyPod, result: Dict[str, Any]) -> None:
        job = self.jobs[pod.job_uid]
        job.results[pod.index] = result
        if job.phase == "Complete":
            # A late Pod result is merged into status and reopens the Job.
            job.phase = "Active"
            job.succeeded_indexes.add(pod.index)
            self._event(
                "legacy_late_result_reopened_job",
                jobUid=job.uid,
                index=pod.index,
                podUid=pod.uid,
                phase=job.phase,
            )

    def try_remove_finalizer(self, job_uid: str) -> bool:
        job = self.jobs[job_uid]
        # The unsafe finalizer waits for every Pod UID ever tracked, including
        # a Pod lost on a dead node.
        unresolved = [
            pod_uid
            for pod_uid in self.finalizer_wait_pods
            if self.pods[pod_uid].job_uid == job_uid
            and self.pods[pod_uid].phase not in ("Succeeded", "Failed")
        ]
        if unresolved:
            self._event(
                "legacy_finalizer_stuck",
                jobUid=job_uid,
                unresolvedPods=unresolved,
            )
            return False
        job.finalizer_removed = True
        job.finalizer = False
        self._event("legacy_finalizer_removed", jobUid=job_uid)
        return True

    def writes_for_index(self, job_uid: str, index: int) -> List[Dict[str, Any]]:
        return [
            write
            for write in self.external_writes
            if write["jobUid"] == job_uid and write["index"] == index
        ]


def run_naive_incident() -> Dict[str, Any]:
    """Run the exact incident pattern against the unsafe controller."""
    controller = NaiveIndexedJobController()
    job = controller.create_job("legacy-primary", "legacy-indexed", 6)

    duplicate_a = controller.launch_pod(
        job.uid, 2, "legacy-primary-index-2-a", "node-a", generation=1
    )
    controller.external_write(duplicate_a, "external-result-index-2-a")
    controller.mark_succeeded(duplicate_a)

    duplicate_b = controller.launch_pod(
        job.uid, 2, "legacy-primary-index-2-b", "node-b", generation=1
    )
    controller.external_write(duplicate_b, "external-result-index-2-b")
    controller.mark_succeeded(duplicate_b)

    lost_pod = controller.launch_pod(
        job.uid, 4, "legacy-primary-index-4-lost", "node-fault", generation=1
    )
    controller.external_write(lost_pod, "external-result-index-4")
    controller.mark_succeeded(
        lost_pod,
        {"resultId": "lost-result-4", "podUid": lost_pod.uid, "payload": "missing"},
    )

    stuck_pod = controller.launch_pod(
        job.uid, 5, "legacy-primary-index-5-node-dead", "node-dead", generation=1
    )
    stuck_pod.phase = "Unknown"

    for index in (0, 1, 3):
        pod = controller.launch_pod(
            job.uid, index, f"legacy-primary-index-{index}-ok", f"node-{index}"
        )
        controller.external_write(pod, f"result-{index}")
        controller.mark_succeeded(pod)

    controller.crash_and_lose_result_store()
    lost_result_missing_after_crash = 4 not in job.results
    controller.complete_job_if_status_count(job)
    finalizer_removed_before_late = controller.try_remove_finalizer(job.uid)

    controller.submit_late_result(
        lost_pod,
        {
            "resultId": "late-result-4",
            "podUid": lost_pod.uid,
            "payload": "recovered-after-complete",
        },
    )
    finalizer_removed_after_late = controller.try_remove_finalizer(job.uid)

    duplicate_writes = controller.writes_for_index(job.uid, 2)
    return {
        "controller": controller,
        "job": job,
        "duplicateIndex": 2,
        "duplicateWriteCount": len(duplicate_writes),
        "duplicateWritePodUids": [write["podUid"] for write in duplicate_writes],
        "lostIndex": 4,
        "lostIndexStatusComplete": 4 in job.succeeded_indexes,
        "lostIndexResultPresentAfterLate": 4 in job.results,
        "lostIndexResultMissingAfterCrash": lost_result_missing_after_crash,
        "jobPhaseAfterLateResult": job.phase,
        "finalizerRemovedBeforeLate": finalizer_removed_before_late,
        "finalizerRemovedAfterLate": finalizer_removed_after_late,
        "finalizerStuck": job.finalizer and not job.finalizer_removed,
        "stuckPodUids": [stuck_pod.uid],
        "eventCount": len(controller.events),
        "reproduced": (
            len(duplicate_writes) == 2
            and 4 in job.succeeded_indexes
            and lost_result_missing_after_crash
            and job.phase == "Active"
            and job.finalizer
        ),
    }
