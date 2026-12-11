"""Bounded maps, queues, and rings with both count and byte accounting."""

from __future__ import annotations

import json
from collections import OrderedDict, deque
from typing import Any, Dict, Iterable, Iterator, List, Optional, Tuple

from .errors import MemoryLimitError


def estimate_bytes(value: Any) -> int:
    """Estimate the serialized size of a domain value."""
    if hasattr(value, "byte_size"):
        try:
            return int(value.byte_size())
        except Exception:
            pass
    if isinstance(value, (str, bytes, bytearray)):
        return len(value)
    try:
        return len(
            json.dumps(
                value,
                ensure_ascii=False,
                sort_keys=True,
                default=lambda obj: getattr(obj, "to_dict", lambda: str(obj))(),
            ).encode("utf-8")
        )
    except (TypeError, ValueError):
        return len(repr(value).encode("utf-8"))


class AccountedMap:
    """Ordered map enforcing separate entry-count and byte budgets."""

    def __init__(
        self,
        name: str,
        max_items: int,
        max_bytes: int,
        evict_lru: bool = False,
    ) -> None:
        self.name = name
        self.max_items = max(1, int(max_items))
        self.max_bytes = max(1, int(max_bytes))
        self.evict_lru = evict_lru
        self._data: "OrderedDict[Any, Any]" = OrderedDict()
        self._sizes: Dict[Any, int] = {}
        self.used_bytes = 0
        self.peak_items = 0
        self.peak_bytes = 0
        self.evictions = 0
        self.rejected = 0

    def __len__(self) -> int:
        return len(self._data)

    def __contains__(self, key: Any) -> bool:
        return key in self._data

    def __getitem__(self, key: Any) -> Any:
        value = self._data[key]
        if self.evict_lru:
            self._data.move_to_end(key)
        return value

    def get(self, key: Any, default: Any = None) -> Any:
        if key not in self._data:
            return default
        return self[key]

    def keys(self) -> "odict_keys":
        return self._data.keys()

    def values(self) -> List[Any]:
        return list(self._data.values())

    def items(self) -> List[Tuple[Any, Any]]:
        return list(self._data.items())

    def put(self, key: Any, value: Any, size: Optional[int] = None) -> Any:
        new_size = int(size if size is not None else estimate_bytes(value))
        if new_size <= 0:
            new_size = 1

        if key in self._data:
            old_size = self._sizes[key]
            projected_bytes = self.used_bytes - old_size + new_size
            if projected_bytes > self.max_bytes:
                self.rejected += 1
                raise MemoryLimitError(
                    f"{self.name}: update of {key!r} would use {projected_bytes} "
                    f"bytes > {self.max_bytes}"
                )
            self._data[key] = value
            self._sizes[key] = new_size
            self.used_bytes = projected_bytes
            if self.evict_lru:
                self._data.move_to_end(key)
            self._update_peaks()
            return value

        if new_size > self.max_bytes:
            self.rejected += 1
            raise MemoryLimitError(
                f"{self.name}: single value is {new_size} bytes > budget {self.max_bytes}"
            )

        while (
            self.evict_lru
            and self._data
            and (len(self._data) >= self.max_items or self.used_bytes + new_size > self.max_bytes)
        ):
            oldest_key, _ = self._data.popitem(last=False)
            self.used_bytes -= self._sizes.pop(oldest_key, 0)
            self.evictions += 1

        if len(self._data) >= self.max_items or self.used_bytes + new_size > self.max_bytes:
            self.rejected += 1
            raise MemoryLimitError(
                f"{self.name}: capacity exceeded "
                f"(items={len(self._data)}/{self.max_items}, "
                f"bytes={self.used_bytes + new_size}/{self.max_bytes})"
            )

        self._data[key] = value
        self._sizes[key] = new_size
        self.used_bytes += new_size
        self._update_peaks()
        return value

    def pop(self, key: Any, default: Any = None) -> Any:
        if key not in self._data:
            if default is not None:
                return default
            raise KeyError(key)
        value = self._data.pop(key)
        self.used_bytes -= self._sizes.pop(key, 0)
        return value

    def remove(self, key: Any) -> bool:
        if key not in self._data:
            return False
        self.pop(key)
        return True

    def clear(self) -> None:
        self._data.clear()
        self._sizes.clear()
        self.used_bytes = 0

    def _update_peaks(self) -> None:
        self.peak_items = max(self.peak_items, len(self._data))
        self.peak_bytes = max(self.peak_bytes, self.used_bytes)

    def stats(self) -> Dict[str, Any]:
        return {
            "name": self.name,
            "items": len(self._data),
            "maxItems": self.max_items,
            "usedBytes": self.used_bytes,
            "maxBytes": self.max_bytes,
            "peakItems": self.peak_items,
            "peakBytes": self.peak_bytes,
            "evictions": self.evictions,
            "rejected": self.rejected,
            "withinLimits": len(self._data) <= self.max_items
            and self.used_bytes <= self.max_bytes,
        }


class BoundedQueue:
    """FIFO queue with hard item and byte limits and selective cancellation."""

    def __init__(self, name: str, max_items: int, max_bytes: int) -> None:
        self.name = name
        self.max_items = max(1, int(max_items))
        self.max_bytes = max(1, int(max_bytes))
        self._items: "deque[Any]" = deque()
        self._sizes: Dict[int, int] = {}
        self._next_id = 1
        self.used_bytes = 0
        self.peak_items = 0
        self.peak_bytes = 0
        self.rejected = 0
        self.cancelled = 0

    def __len__(self) -> int:
        return len(self._items)

    def __iter__(self) -> Iterator[Any]:
        return iter(self._items)

    def put(self, item: Any, size: Optional[int] = None) -> Any:
        item_id = getattr(item, "task_id", None) or f"queue-{self._next_id}"
        if not isinstance(item_id, int):
            self._next_id += 1
        else:
            self._next_id = max(self._next_id, item_id + 1)
        new_size = int(size if size is not None else estimate_bytes(item))
        if new_size <= 0:
            new_size = 1
        if new_size > self.max_bytes:
            self.rejected += 1
            raise MemoryLimitError(
                f"{self.name}: task is {new_size} bytes > budget {self.max_bytes}"
            )
        if len(self._items) >= self.max_items or self.used_bytes + new_size > self.max_bytes:
            self.rejected += 1
            raise MemoryLimitError(
                f"{self.name}: queue capacity exceeded "
                f"(items={len(self._items)}/{self.max_items}, "
                f"bytes={self.used_bytes + new_size}/{self.max_bytes})"
            )
        key = id(item)
        self._items.append(item)
        self._sizes[key] = new_size
        self.used_bytes += new_size
        self.peak_items = max(self.peak_items, len(self._items))
        self.peak_bytes = max(self.peak_bytes, self.used_bytes)
        return item

    def peek(self) -> Any:
        return self._items[0] if self._items else None

    def pop(self) -> Any:
        if not self._items:
            raise IndexError("queue is empty")
        item = self._items.popleft()
        self.used_bytes -= self._sizes.pop(id(item), 0)
        return item

    def remove_if(self, predicate) -> int:
        kept: "deque[Any]" = deque()
        removed = 0
        for item in self._items:
            if predicate(item):
                self.used_bytes -= self._sizes.pop(id(item), 0)
                removed += 1
            else:
                kept.append(item)
        self._items = kept
        self.cancelled += removed
        return removed

    def remove_for_job(self, job_uid: str) -> int:
        return self.remove_if(lambda task: getattr(task, "job_uid", None) == job_uid)

    def stats(self) -> Dict[str, Any]:
        return {
            "name": self.name,
            "items": len(self._items),
            "maxItems": self.max_items,
            "usedBytes": self.used_bytes,
            "maxBytes": self.max_bytes,
            "peakItems": self.peak_items,
            "peakBytes": self.peak_bytes,
            "rejected": self.rejected,
            "cancelled": self.cancelled,
            "withinLimits": len(self._items) <= self.max_items
            and self.used_bytes <= self.max_bytes,
        }


class BoundedRing:
    """Lossy diagnostic ring with count and byte budgets."""

    def __init__(self, name: str, max_items: int, max_bytes: int) -> None:
        self.name = name
        self.max_items = max(1, int(max_items))
        self.max_bytes = max(1, int(max_bytes))
        self._items: "deque[Dict[str, Any]]" = deque()
        self._sizes: "deque[int]" = deque()
        self.used_bytes = 0
        self.dropped = 0

    def __len__(self) -> int:
        return len(self._items)

    def append(self, event: Dict[str, Any]) -> None:
        size = estimate_bytes(event)
        if size > self.max_bytes:
            event = dict(event)
            event["detail"] = str(event.get("detail", ""))[:256]
            size = estimate_bytes(event)
        self._items.append(event)
        self._sizes.append(size)
        self.used_bytes += size
        while len(self._items) > self.max_items or self.used_bytes > self.max_bytes:
            self._items.popleft()
            self.used_bytes -= self._sizes.popleft()
            self.dropped += 1

    def items(self) -> List[Dict[str, Any]]:
        return list(self._items)

    def stats(self) -> Dict[str, Any]:
        return {
            "name": self.name,
            "items": len(self._items),
            "maxItems": self.max_items,
            "usedBytes": self.used_bytes,
            "maxBytes": self.max_bytes,
            "dropped": self.dropped,
            "withinLimits": len(self._items) <= self.max_items
            and self.used_bytes <= self.max_bytes,
        }
