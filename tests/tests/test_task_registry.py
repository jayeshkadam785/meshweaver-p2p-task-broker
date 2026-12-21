"""Unit tests for Task models, TaskRegistry, and WorkerPool execution."""

import asyncio
import unittest
from meshweaver.task import Task, TaskResult, TaskStatus, TaskRegistry
from meshweaver.worker import WorkerPool


class TestTaskRegistry(unittest.IsolatedAsyncioTestCase):

    def setUp(self):
        self.registry = TaskRegistry()

    async def test_builtin_echo(self):
        res = await self.registry.execute("echo", ["hello", 42], {"key": "val"})
        self.assertEqual(res["args"], ["hello", 42])
        self.assertEqual(res["kwargs"], {"key": "val"})

    async def test_builtin_fibonacci(self):
        res = await self.registry.execute("math.fibonacci", [10], {})
        self.assertEqual(res, 55)

        res0 = await self.registry.execute("math.fibonacci", [0], {})
        self.assertEqual(res0, 0)

    async def test_builtin_primes(self):
        res = await self.registry.execute("math.primes", [20], {})
        self.assertEqual(res, [2, 3, 5, 7, 11, 13, 17, 19])

    async def test_builtin_data_transform(self):
        res = await self.registry.execute("data.transform", [["a", "b", "c"], "uppercase"], {})
        self.assertEqual(res, ["A", "B", "C"])

        res_sq = await self.registry.execute("data.transform", [[1, 2, 3, 4], "square"], {})
        self.assertEqual(res_sq, [1, 4, 9, 16])

    async def test_custom_handler_registration(self):
        @self.registry.register("custom.multiplier")
        def multiply(x: int, factor: int = 2) -> int:
            return x * factor

        res = await self.registry.execute("custom.multiplier", [21], {"factor": 3})
        self.assertEqual(res, 63)

    async def test_custom_async_handler(self):
        @self.registry.register("custom.async_greet")
        async def greet(name: str) -> str:
            await asyncio.sleep(0.01)
            return f"Hello, {name}!"

        res = await self.registry.execute("custom.async_greet", ["MeshWeaver"], {})
        self.assertEqual(res, "Hello, MeshWeaver!")

    def test_task_serialization_roundtrip(self):
        task = Task(
            name="math.fibonacci",
            args=[30],
            kwargs={},
            timeout=15.0,
            tags=["cpu", "fast"],
        )
        task_dict = task.to_dict()
        restored = Task.from_dict(task_dict)

        self.assertEqual(restored.task_id, task.task_id)
        self.assertEqual(restored.name, "math.fibonacci")
        self.assertEqual(restored.args, [30])
        self.assertEqual(restored.timeout, 15.0)
        self.assertEqual(restored.tags, ["cpu", "fast"])


class TestWorkerPool(unittest.IsolatedAsyncioTestCase):

    async def test_worker_execution_success(self):
        registry = TaskRegistry()
        pool = WorkerPool("worker-1", registry, max_workers=2)

        task = Task(name="echo", args=["test-worker"])
        result = await pool.execute_task(task)

        self.assertEqual(result.status, TaskStatus.COMPLETED)
        self.assertEqual(result.result["args"], ["test-worker"])
        self.assertEqual(task.status, TaskStatus.COMPLETED)
        self.assertEqual(pool.tasks_succeeded, 1)

    async def test_worker_execution_timeout(self):
        registry = TaskRegistry()
        pool = WorkerPool("worker-1", registry, max_workers=2)

        # Task with 0.1s timeout attempting to sleep 1.0s
        task = Task(name="sleep", args=[1.0], timeout=0.1)
        result = await pool.execute_task(task)

        self.assertEqual(result.status, TaskStatus.TIMED_OUT)
        self.assertIn("timeout", result.error.lower())
        self.assertEqual(task.status, TaskStatus.TIMED_OUT)
        self.assertEqual(pool.tasks_timed_out, 1)

    async def test_worker_concurrency_limit(self):
        registry = TaskRegistry()
        pool = WorkerPool("worker-1", registry, max_workers=2)

        tasks = [Task(name="sleep", args=[0.1]) for _ in range(4)]
        start_t = asyncio.get_event_loop().time()
        results = await asyncio.gather(*(pool.execute_task(t) for t in tasks))
        elapsed = asyncio.get_event_loop().time() - start_t

        self.assertTrue(all(r.status == TaskStatus.COMPLETED for r in results))
        # 4 tasks with 2 slots taking 0.1s each should take >= 0.18s
        self.assertGreaterEqual(elapsed, 0.15)


if __name__ == "__main__":
    unittest.main()
