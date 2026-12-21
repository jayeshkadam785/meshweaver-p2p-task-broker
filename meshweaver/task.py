"""Task data structures, status lifecycle, execution registry, and built-in task handlers."""

from __future__ import annotations
import asyncio
import dataclasses
import inspect
import math
import os
import platform
import subprocess
import time
import uuid
from typing import Any, Callable, Dict, List, Optional, Tuple, Union


class TaskStatus:
    PENDING = "PENDING"
    OFFERED = "OFFERED"
    RUNNING = "RUNNING"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"
    TIMED_OUT = "TIMED_OUT"
    CANCELLED = "CANCELLED"

    ALL = {PENDING, OFFERED, RUNNING, COMPLETED, FAILED, TIMED_OUT, CANCELLED}
    TERMINAL = {COMPLETED, FAILED, TIMED_OUT, CANCELLED}


@dataclasses.dataclass
class Task:
    """Represents a distributed asynchronous task managed across the mesh."""
    name: str
    args: List[Any] = dataclasses.field(default_factory=list)
    kwargs: Dict[str, Any] = dataclasses.field(default_factory=dict)
    task_id: str = dataclasses.field(default_factory=lambda: uuid.uuid4().hex)
    status: str = TaskStatus.PENDING
    origin_node: str = ""
    origin_addr: Tuple[str, int] = ("127.0.0.1", 0)
    assigned_node: Optional[str] = None
    assigned_addr: Optional[Tuple[str, int]] = None
    lease_expiry: float = 0.0
    created_at: float = dataclasses.field(default_factory=time.time)
    started_at: Optional[float] = None
    finished_at: Optional[float] = None
    timeout: float = 60.0
    retries: int = 0
    max_retries: int = 3
    result: Any = None
    error: Optional[str] = None
    tags: List[str] = dataclasses.field(default_factory=list)

    def to_dict(self) -> Dict[str, Any]:
        """Converts task to a JSON-serializable dictionary."""
        return {
            "task_id": self.task_id,
            "name": self.name,
            "args": self.args,
            "kwargs": self.kwargs,
            "status": self.status,
            "origin_node": self.origin_node,
            "origin_addr": list(self.origin_addr) if self.origin_addr else None,
            "assigned_node": self.assigned_node,
            "assigned_addr": list(self.assigned_addr) if self.assigned_addr else None,
            "lease_expiry": self.lease_expiry,
            "created_at": self.created_at,
            "started_at": self.started_at,
            "finished_at": self.finished_at,
            "timeout": self.timeout,
            "retries": self.retries,
            "max_retries": self.max_retries,
            "result": self.result,
            "error": self.error,
            "tags": self.tags,
        }

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> Task:
        """Constructs a Task instance from a dictionary."""
        origin_addr = tuple(data.get("origin_addr") or ("127.0.0.1", 0))
        assigned_addr_raw = data.get("assigned_addr")
        assigned_addr = tuple(assigned_addr_raw) if assigned_addr_raw else None
        return cls(
            task_id=data.get("task_id", uuid.uuid4().hex),
            name=data["name"],
            args=data.get("args", []),
            kwargs=data.get("kwargs", {}),
            status=data.get("status", TaskStatus.PENDING),
            origin_node=data.get("origin_node", ""),
            origin_addr=origin_addr,  # type: ignore
            assigned_node=data.get("assigned_node"),
            assigned_addr=assigned_addr,  # type: ignore
            lease_expiry=float(data.get("lease_expiry", 0.0)),
            created_at=float(data.get("created_at", time.time())),
            started_at=data.get("started_at"),
            finished_at=data.get("finished_at"),
            timeout=float(data.get("timeout", 60.0)),
            retries=int(data.get("retries", 0)),
            max_retries=int(data.get("max_retries", 3)),
            result=data.get("result"),
            error=data.get("error"),
            tags=data.get("tags", []),
        )

    @property
    def is_terminal(self) -> bool:
        return self.status in TaskStatus.TERMINAL

    @property
    def duration(self) -> Optional[float]:
        if self.started_at:
            end = self.finished_at or time.time()
            return end - self.started_at
        return None


@dataclasses.dataclass
class TaskResult:
    """Execution outcome package returned by worker."""
    task_id: str
    status: str
    result: Any = None
    error: Optional[str] = None
    execution_time: float = 0.0
    worker_id: str = ""

    def to_dict(self) -> Dict[str, Any]:
        return dataclasses.asdict(self)

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> TaskResult:
        return cls(**data)


class TaskRegistry:
    """Registry for task handler functions (both async and sync)."""

    def __init__(self) -> None:
        self._handlers: Dict[str, Callable[..., Any]] = {}
        self._register_builtins()

    def register(self, name: Optional[str] = None) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
        """Decorator to register a function as a task handler."""
        def decorator(fn: Callable[..., Any]) -> Callable[..., Any]:
            handler_name = name or fn.__name__
            self._handlers[handler_name] = fn
            return fn
        return decorator

    def add_handler(self, name: str, fn: Callable[..., Any]) -> None:
        """Register a handler function explicitly."""
        self._handlers[name] = fn

    def get_handler(self, name: str) -> Optional[Callable[..., Any]]:
        return self._handlers.get(name)

    def list_tasks(self) -> List[str]:
        return sorted(list(self._handlers.keys()))

    async def execute(self, name: str, args: List[Any], kwargs: Dict[str, Any]) -> Any:
        """Invokes a task handler asynchronously, supporting both coroutines and regular functions."""
        handler = self._handlers.get(name)
        if not handler:
            raise ValueError(f"Task '{name}' is not registered. Available: {self.list_tasks()}")

        if inspect.iscoroutinefunction(handler):
            return await handler(*args, **kwargs)
        else:
            # Run CPU or synchronous functions in the default asyncio threadpool
            loop = asyncio.get_running_loop()
            return await loop.run_in_executor(None, lambda: handler(*args, **kwargs))

    def _register_builtins(self) -> None:
        """Registers a rich set of built-in compute, I/O, and diagnostic tasks."""

        @self.register("echo")
        def _echo(*args: Any, **kwargs: Any) -> Dict[str, Any]:
            return {"args": list(args), "kwargs": kwargs, "timestamp": time.time()}

        @self.register("sleep")
        async def _sleep(seconds: float = 1.0, value: Any = "done") -> Any:
            await asyncio.sleep(float(seconds))
            return value

        @self.register("math.fibonacci")
        def _fibonacci(n: int) -> int:
            n = int(n)
            if n < 0:
                raise ValueError("n must be non-negative")
            if n <= 1:
                return n
            a, b = 0, 1
            for _ in range(2, n + 1):
                a, b = b, a + b
            return b

        @self.register("math.primes")
        def _primes(limit: int) -> List[int]:
            limit = int(limit)
            if limit < 2:
                return []
            sieve = [True] * (limit + 1)
            sieve[0] = sieve[1] = False
            for p in range(2, int(math.isqrt(limit)) + 1):
                if sieve[p]:
                    for i in range(p * p, limit + 1, p):
                        sieve[i] = False
            return [p for p in range(2, limit + 1) if sieve[p]]

        @self.register("data.transform")
        def _transform(items: List[Any], operation: str = "uppercase") -> List[Any]:
            if operation == "uppercase":
                return [str(x).upper() for x in items]
            elif operation == "square":
                return [x * x for x in items]
            elif operation == "reverse":
                return list(reversed(items))
            else:
                return items

        @self.register("system.info")
        def _sys_info() -> Dict[str, Any]:
            return {
                "os": platform.system(),
                "os_release": platform.release(),
                "architecture": platform.machine(),
                "python_version": platform.python_version(),
                "cpu_count": os.cpu_count(),
                "time": time.time(),
            }

        @self.register("benchmark.work")
        def _benchmark(iterations: int = 500_000) -> Dict[str, Any]:
            start = time.perf_counter()
            total = 0
            for i in range(int(iterations)):
                total = (total + i * 3) % 1_000_003
            elapsed = time.perf_counter() - start
            return {"iterations": iterations, "checksum": total, "elapsed_seconds": elapsed}

        @self.register("shell.run")
        def _shell(command: str, timeout: float = 10.0) -> Dict[str, Any]:
            """Execute a shell command with strict timeout."""
            res = subprocess.run(
                command,
                shell=True,
                capture_output=True,
                text=True,
                timeout=timeout,
            )
            return {
                "returncode": res.returncode,
                "stdout": res.stdout,
                "stderr": res.stderr,
            }
