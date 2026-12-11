"""Deterministic Indexed Job completion safety validator."""

from .models import (
    JobPhase,
    IndexPhase,
    Outcome,
    PodPhase,
    ResourceLimits,
)
from .coordinator import JobCoordinator
from .scenarios import run_canonical, run_chaos_campaign, run_capacity_stress
from .performance import run_slo_benchmark

__version__ = "0.1.0"

__all__ = [
    "JobCoordinator",
    "JobPhase",
    "IndexPhase",
    "Outcome",
    "PodPhase",
    "ResourceLimits",
    "run_canonical",
    "run_chaos_campaign",
    "run_capacity_stress",
    "run_slo_benchmark",
    "__version__",
]
