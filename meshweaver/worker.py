"""Local worker execution engine, concurrency pool, lease heartbeat generator, and metrics."""

from __future__ import annotations
import asyncio
import logging
import time
import traceback
from typing import Any, Callable, Coroutine, Dict, Optional

from .task import Task, TaskResult, TaskStatus, TaskRegistry

logger = logging.getLogger("meshweaver.worker")


class WorkerPool:
    """Manages asynchronous local execution of claimed tasks."""

    def __init__(
        self,
        node_id: str,
        registry: TaskRegistry,
        max_workers: int = 4,
        heartbeat_callback: Optional[Callable[[Task], Coroutine[Any, Any, None]]] = None,
        heartbeat_interval: float = 3.0,
    ) -> None:
        self.node_id = node_id
        self.registry = registry
        self._max_workers = max_workers
        self.heartbeat_callback = heartbeat_callback
        self.heartbeat_interval = heartbeat_interval
        self._semaphore = asyncio.Semaphore(max_workers)
        self._running_tasks: Dict[str, asyncio.Task] = {}
        self._active_task_models: Dict[str, Task] = {}
        self._heartbeat_loops: Dict[str, asyncio.Task] = {}
        self._lock = asyncio.Lock()

        # Cumulative Metrics
        self.tasks_executed = 0
        self.tasks_succeeded = 0
        self.tasks_failed = 0
        self.tasks_timed_out = 0
        self.total_runtime = 0.0

    @property
    def max_workers(self) -> int:
        return self._max_workers

    @max_workers.setter
    def max_workers(self, value: int) -> None:
        diff = value - self._max_workers
        self._max_workers = value
        if diff > 0 and hasattr(self, "_semaphore"):
            for _ in range(diff):
                self._semaphore.release()

    @property
    def active_count(self) -> int:
        return len(self._running_tasks)

    @property
    def has_capacity(self) -> bool:
        return len(self._running_tasks) < self._max_workers

    def get_active_tasks(self) -> Dict[str, Task]:
        return dict(self._active_task_models)

    async def execute_task(self, task: Task) -> TaskResult:
        """Executes a task locally with concurrency limits, timeout, and lease heartbeats."""
        await self._semaphore.acquire()

        async with self._lock:
            task.status = TaskStatus.RUNNING
            task.started_at = time.time()
            self._active_task_models[task.task_id] = task

        # Start periodic lease heartbeat back to origin node if remote
        if self.heartbeat_callback and task.origin_node and task.origin_node != self.node_id:
            self._heartbeat_loops[task.task_id] = asyncio.create_task(
                self._run_heartbeat_loop(task)
            )

        start_time = time.perf_counter()
        result_payload = None
        error_msg = None
        status = TaskStatus.COMPLETED

        run_task = asyncio.create_task(
            self.registry.execute(task.name, task.args, task.kwargs)
        )
        self._running_tasks[task.task_id] = run_task

        try:
            logger.info(f"Worker {self.node_id} started execution of task {task.task_id} ({task.name})")
            result_payload = await asyncio.wait_for(run_task, timeout=task.timeout)
            logger.info(f"Task {task.task_id} finished successfully")
        except asyncio.TimeoutError:
            status = TaskStatus.TIMED_OUT
            error_msg = f"Task exceeded timeout of {task.timeout} seconds."
            logger.warning(f"Task {task.task_id} timed out after {task.timeout}s")
        except asyncio.CancelledError:
            status = TaskStatus.CANCELLED
            error_msg = "Task execution was cancelled."
            logger.info(f"Task {task.task_id} was cancelled")
        except Exception as e:
            status = TaskStatus.FAILED
            error_msg = f"{type(e).__name__}: {str(e)}\n{traceback.format_exc()}"
            logger.error(f"Task {task.task_id} execution failed: {e}")
        finally:
            elapsed = time.perf_counter() - start_time
            self._semaphore.release()

            # Clean up heartbeat loop
            hb_loop = self._heartbeat_loops.pop(task.task_id, None)
            if hb_loop and not hb_loop.done():
                hb_loop.cancel()
                try:
                    await hb_loop
                except asyncio.CancelledError:
                    pass

            async with self._lock:
                self._running_tasks.pop(task.task_id, None)
                self._active_task_models.pop(task.task_id, None)

                # Record metrics
                self.tasks_executed += 1
                self.total_runtime += elapsed
                if status == TaskStatus.COMPLETED:
                    self.tasks_succeeded += 1
                elif status == TaskStatus.TIMED_OUT:
                    self.tasks_timed_out += 1
                elif status == TaskStatus.FAILED:
                    self.tasks_failed += 1

                task.status = status
                task.finished_at = time.time()
                task.result = result_payload
                task.error = error_msg

        return TaskResult(
            task_id=task.task_id,
            status=status,
            result=result_payload,
            error=error_msg,
            execution_time=elapsed,
            worker_id=self.node_id,
        )

    async def _run_heartbeat_loop(self, task: Task) -> None:
        """Sends periodic lease renewal heartbeats while task is running."""
        try:
            while True:
                await asyncio.sleep(self.heartbeat_interval)
                if self.heartbeat_callback:
                    try:
                        await self.heartbeat_callback(task)
                    except Exception as e:
                        logger.warning(f"Failed sending heartbeat for task {task.task_id}: {e}")
        except asyncio.CancelledError:
            pass

    async def cancel_task(self, task_id: str) -> bool:
        """Cancels a currently executing local task."""
        async with self._lock:
            task = self._running_tasks.get(task_id)
            if task and not task.done():
                task.cancel()
                return True
        return False

    async def shutdown(self, timeout: float = 5.0) -> None:
        """Gracefully cancels all running tasks on shutdown."""
        tasks = list(self._running_tasks.values())
        for t in tasks:
            if not t.done():
                t.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
