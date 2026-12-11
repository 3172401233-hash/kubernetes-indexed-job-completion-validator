import unittest

from indexed_job_completion_validator.bounded import AccountedMap, BoundedQueue
from indexed_job_completion_validator.errors import MemoryLimitError


class BoundedContainerTests(unittest.TestCase):
    def test_map_enforces_item_count_and_lru_eviction(self):
        store = AccountedMap("test", max_items=2, max_bytes=10_000, evict_lru=True)
        store.put("a", {"value": 1})
        store.put("b", {"value": 2})
        store["a"]
        store.put("c", {"value": 3})

        self.assertEqual(len(store), 2)
        self.assertNotIn("b", store)
        self.assertIn("a", store)
        self.assertIn("c", store)
        self.assertGreaterEqual(store.evictions, 1)
        self.assertTrue(store.stats()["withinLimits"])

    def test_fifo_eviction_without_lru_access(self):
        store = AccountedMap("test", max_items=2, max_bytes=10_000, evict_lru=True)
        store.put("a", {"value": 1})
        store.put("b", {"value": 2})
        store.put("c", {"value": 3})
        self.assertNotIn("a", store)
        self.assertIn("b", store)
        self.assertIn("c", store)

    def test_map_rejects_oversized_value_and_byte_budget(self):
        store = AccountedMap("test", max_items=10, max_bytes=16)
        with self.assertRaises(MemoryLimitError):
            store.put("large", "x" * 32)
        store.put("small", "abc")
        with self.assertRaises(MemoryLimitError):
            store.put("second", "y" * 20)
        self.assertEqual(store.used_bytes, 3)

    def test_queue_hard_limit_and_job_cancellation(self):
        queue = BoundedQueue("tasks", max_items=2, max_bytes=10_000)
        queue.put(type("Task", (), {"job_uid": "job-a", "task_id": 1})())
        queue.put(type("Task", (), {"job_uid": "job-b", "task_id": 2})())
        with self.assertRaises(MemoryLimitError):
            queue.put(type("Task", (), {"job_uid": "job-c", "task_id": 3})())
        removed = queue.remove_for_job("job-a")
        self.assertEqual(removed, 1)
        self.assertEqual(len(queue), 1)
        self.assertEqual(queue.peek().job_uid, "job-b")


if __name__ == "__main__":
    unittest.main()
