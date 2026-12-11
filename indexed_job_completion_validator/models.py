"""Immutable-ish domain records for an Indexed Job completion protocol."""

from __future__ import annotations

from dataclasses import dataclass, field, asdict
from enum import Enum
from typing import Any, Dict, List, Optional

from .limits import ResourceLimits


class JobPhase(str, Enum):
    PENDING = "Pending"
    ACTIVE = "Active"
    CANCELLING = "Cancelling"
    COMPLETE = "Complete"
    FAILED = "Failed"
    CANCELLED = "Cancelled"


class IndexPhase(str, Enum):
    PENDING = "Pending"
    RUNNING = "Running"
    UNCERTAIN = "Uncertain"
    CONFIRMED = "Confirmed"
    CANCELLED = "Cancelled"
    FAILED = "Failed"


class PodPhase(str, Enum):
    PENDING = "Pending"
    RUNNING = "Running"
    SUCCEEDED = "Succeeded"
    FAILED = "Failed"
    UNKNOWN = "Unknown"


class Outcome(str, Enum):
    SUCCEEDED = "Succeeded"
    FAILED = "Failed"
    UNKNOWN = "Unknown"


class TaskKind(str, Enum):
    JOB_RECONCILE = "job-reconcile"
    RETRY_BACKOFF = "retry-backoff"
    RESULT_RECONCILE = "result-reconcile"
    FINALIZER_CLEANUP = "finalizer-cleanup"


class FinalizerState(str, Enum):
    ACTIVE = "Active"
    REMOVING = "Removing"
    REMOVED = "Removed"


@dataclass
class JobSpec:
    uid: str
    name: str
    completions: int
    namespace: str = "batch"
    completion_mode: str = "Indexed"
    parallelism: Optional[int] = None
    max_attempts: int = 3
    external_effect_required: bool = True
    recovery_deadline_ms: int = 5000

    def __post_init__(self) -> None:
        if not self.uid:
            raise ValueError("job uid is required")
        if not self.name:
            raise ValueError("job name is required")
        if int(self.completions) < 1:
            raise ValueError("completions must be positive")
        if self.completion_mode != "Indexed":
            raise ValueError("this validator models completionMode=Indexed")
        if self.parallelism is None:
            self.parallelism = self.completions
        self.completions = int(self.completions)
        self.parallelism = int(self.parallelism)
        self.max_attempts = int(self.max_attempts)

    @property
    def key(self) -> str:
        return f"{self.namespace}/{self.name}"

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


@dataclass
class Lease:
    lease_id: str
    job_uid: str
    index: int
    generation: int
    pod_uid: str
    pod_name: str
    node: str
    controller_incarnation: int
    claimed_at_ms: int
    active: bool = True
    ended_at_ms: Optional[int] = None
    end_reason: Optional[str] = None

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


@dataclass
class IndexRecord:
    job_uid: str
    index: int
    phase: IndexPhase = IndexPhase.PENDING
    generation: int = 0
    attempts: int = 0
    active_lease: Optional[Lease] = None
    last_pod_uid: Optional[str] = None
    last_result_id: Optional[str] = None
    retry_at_ms: Optional[int] = None
    updated_at_ms: int = 0
    last_error: Optional[str] = None

    def to_dict(self) -> Dict[str, Any]:
        data = asdict(self)
        data["phase"] = self.phase.value
        return data


@dataclass
class PodRecord:
    pod_uid: str
    name: str
    namespace: str
    job_uid: str
    index: int
    generation: int
    node: str
    phase: PodPhase = PodPhase.PENDING
    controller_incarnation: int = 1
    lease_id: Optional[str] = None
    created_at_ms: int = 0
    started_at_ms: Optional[int] = None
    finished_at_ms: Optional[int] = None
    deletion_timestamp_ms: Optional[int] = None
    fenced: bool = False
    reason: Optional[str] = None

    def to_dict(self) -> Dict[str, Any]:
        data = asdict(self)
        data["phase"] = self.phase.value
        return data


@dataclass
class ResultSubmission:
    result_id: str
    job_uid: str
    index: int
    pod_uid: str
    generation: int
    outcome: Outcome
    digest: str
    effect_key: Optional[str] = None
    submitted_at_ms: int = 0
    controller_incarnation: int = 1
    accepted: bool = False
    action: str = "stored"
    reject_reason: Optional[str] = None

    def to_dict(self) -> Dict[str, Any]:
        data = asdict(self)
        data["outcome"] = self.outcome.value
        return data


@dataclass
class ConfirmedIndex:
    index: int
    result_id: str
    pod_uid: str
    generation: int
    effect_key: Optional[str]
    digest: str
    confirmed_at_ms: int

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


@dataclass
class JobRecord:
    spec: JobSpec
    phase: JobPhase = JobPhase.ACTIVE
    resource_version: int = 1
    controller_incarnation: int = 1
    created_at_ms: int = 0
    updated_at_ms: int = 0
    completed_at_ms: Optional[int] = None
    deletion_timestamp_ms: Optional[int] = None
    cancellation_requested: bool = False
    confirmed: Dict[int, ConfirmedIndex] = field(default_factory=dict)
    cancelled_indexes: List[int] = field(default_factory=list)
    condition_message: str = ""
    finalizer_key: Optional[str] = None

    @property
    def uid(self) -> str:
        return self.spec.uid

    @property
    def finalizer_name(self) -> str:
        return "batch.kubernetes.io/job-tracking"

    def confirmed_count(self) -> int:
        return len(self.confirmed)

    def all_indexes_confirmed(self) -> bool:
        return len(self.confirmed) == self.spec.completions

    def terminal_signature(self) -> Dict[str, Any]:
        return {
            "phase": self.phase.value,
            "resourceVersion": self.resource_version,
            "completedAtMs": self.completed_at_ms,
            "confirmed": {
                str(index): item.to_dict()
                for index, item in sorted(self.confirmed.items())
            },
            "cancelledIndexes": list(self.cancelled_indexes),
        }

    def to_dict(self) -> Dict[str, Any]:
        return {
            "spec": self.spec.to_dict(),
            "phase": self.phase.value,
            "resourceVersion": self.resource_version,
            "controllerIncarnation": self.controller_incarnation,
            "createdAtMs": self.created_at_ms,
            "updatedAtMs": self.updated_at_ms,
            "completedAtMs": self.completed_at_ms,
            "deletionTimestampMs": self.deletion_timestamp_ms,
            "cancellationRequested": self.cancellation_requested,
            "confirmed": {str(k): v.to_dict() for k, v in self.confirmed.items()},
            "cancelledIndexes": list(self.cancelled_indexes),
            "conditionMessage": self.condition_message,
            "finalizerKey": self.finalizer_key,
        }


@dataclass
class FinalizerRecord:
    key: str
    job_uid: str
    namespace: str
    name: str
    finalizer: str
    state: FinalizerState = FinalizerState.ACTIVE
    added_at_ms: int = 0
    removal_due_ms: Optional[int] = None
    removed_at_ms: Optional[int] = None
    attempts: int = 0
    last_error: Optional[str] = None

    def to_dict(self) -> Dict[str, Any]:
        data = asdict(self)
        data["state"] = self.state.value
        return data


@dataclass
class WaitingTask:
    task_id: str
    kind: TaskKind
    key: str
    job_uid: str
    index: int = -1
    priority: int = 0
    enqueued_at_ms: int = 0
    run_at_ms: int = 0
    deadline_ms: Optional[int] = None
    payload_size: int = 64
    status: str = "Pending"
    attempts: int = 0

    def byte_size(self) -> int:
        return len(repr(self.to_dict()).encode("utf-8"))

    def to_dict(self) -> Dict[str, Any]:
        data = asdict(self)
        data["kind"] = self.kind.value
        return data


@dataclass
class ExternalEffect:
    key: str
    job_uid: str
    index: int
    digest: str
    writer_pod_uid: str
    writer_generation: int
    committed_at_ms: int
    backend_writes: int = 1
    applications: int = 1
    dedup_hits: int = 0

    def byte_size(self) -> int:
        return len(repr(self.to_dict()).encode("utf-8"))

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


@dataclass
class CheckResult:
    group: str
    name: str
    passed: bool
    detail: str
    metrics: Dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


def default_limits() -> ResourceLimits:
    return ResourceLimits.standard()
