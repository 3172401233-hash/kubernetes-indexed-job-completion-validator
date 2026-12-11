"""Idempotent external-effect ledger with a hard bounded map."""

from __future__ import annotations

import threading
from dataclasses import dataclass
from typing import Any, Dict, Optional

from .bounded import AccountedMap
from .errors import EffectKeyConflict, MemoryLimitError
from .limits import ResourceLimits
from .models import ExternalEffect


@dataclass
class EffectReceipt:
    effect: ExternalEffect
    created: bool
    backend_writes: int
    dedup_hit: bool

    def to_dict(self) -> Dict[str, Any]:
        return {
            "effect": self.effect.to_dict(),
            "created": self.created,
            "backendWrites": self.backend_writes,
            "dedupHit": self.dedup_hit,
        }


class ExternalEffectLedger:
    """Model the external system as a keyed, atomic idempotency store."""

    def __init__(self, limits: Optional[ResourceLimits] = None) -> None:
        self.limits = limits or ResourceLimits.standard()
        self.effects = AccountedMap(
            "external_effects",
            self.limits.max_effects,
            self.limits.effect_bytes,
            evict_lru=False,
        )
        self._lock = threading.RLock()
        self.total_backend_writes = 0
        self.total_dedup_hits = 0

    @staticmethod
    def stable_key(job_uid: str, index: int) -> str:
        return f"effect:{job_uid}:index-{index}:completion"

    def apply(
        self,
        key: str,
        *,
        job_uid: str,
        index: int,
        digest: str,
        writer_pod_uid: str,
        writer_generation: int,
        committed_at_ms: int,
    ) -> EffectReceipt:
        with self._lock:
            existing = self.effects.get(key)
            if existing is not None:
                if existing.digest != digest:
                    raise EffectKeyConflict(
                        f"effect key {key} used with digest "
                        f"{existing.digest!r} and {digest!r}"
                    )
                existing.applications += 1
                existing.dedup_hits += 1
                self.total_dedup_hits += 1
                self.effects.put(key, existing)
                return EffectReceipt(existing, False, 0, True)

            effect = ExternalEffect(
                key=key,
                job_uid=job_uid,
                index=index,
                digest=digest,
                writer_pod_uid=writer_pod_uid,
                writer_generation=writer_generation,
                committed_at_ms=committed_at_ms,
                backend_writes=1,
                applications=1,
                dedup_hits=0,
            )
            try:
                self.effects.put(key, effect)
            except MemoryLimitError:
                raise
            self.total_backend_writes += 1
            return EffectReceipt(effect, True, 1, False)

    def get(self, key: str) -> Optional[ExternalEffect]:
        return self.effects.get(key)

    def for_job(self, job_uid: str):
        return [effect for effect in self.effects.values() if effect.job_uid == job_uid]

    def stats(self) -> Dict[str, Any]:
        stats = self.effects.stats()
        stats["totalBackendWrites"] = self.total_backend_writes
        stats["totalDedupHits"] = self.total_dedup_hits
        return stats
