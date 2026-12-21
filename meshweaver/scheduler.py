"""Decentralized lease-based task scheduler, auction protocol, work-stealing, and failover engine."""

from __future__ import annotations
import asyncio
import dataclasses
import logging
import time
from typing import Any, Callable, Coroutine, Dict, List, Optional, Tuple

from .task import Task, TaskResult, TaskStatus
from .discovery import PeerManager
from .worker import WorkerPool

logger = logging.getLogger("meshweaver.scheduler")


@dataclasses.dataclass
class TaskLease:
    task_id: str
    worker_id: str
    worker_addr: Tuple[str, int]
    granted_at: float
    expires_at: float
    renewals: int = 0


class DistributedScheduler:
    """Orchestrates decentralized task leasing, auctions, work-stealing, and failover recovery."""

    def __init__(
        self,
        node_id: str,
        peer_manager: PeerManager,
        worker_pool: WorkerPool,
        lease_ttl: float = 10.0,
        claim_timeout: float = 2.0,
        work_steal_interval: float = 2.5,
        send_message_cb: Optional[Callable[[Tuple[str, int], str, Dict[str, Any]], Coroutine[Any, Any, None]]] = None,
    ) -> None:
        self.node_id = node_id
        self.peer_manager = peer_manager
        self.worker_pool = worker_pool
        self.lease_ttl = lease_ttl
        self.claim_timeout = claim_timeout
        self.work_steal_interval = work_steal_interval
        self.send_message_cb = send_message_cb

        # Storage
        self._all_tasks: Dict[str, Task] = {}
        self._local_pending_queue: List[Task] = []
        self._active_leases: Dict[str, TaskLease] = {}
        self._task_futures: Dict[str, asyncio.Future[Task]] = {}

        self._lock = asyncio.Lock()
        self._running = False
        self._watchdog_task: Optional[asyncio.Task] = None
        self._steal_task: Optional[asyncio.Task] = None

    async def start(self) -> None:
        self._running = True
        self._watchdog_task = asyncio.create_task(self._lease_watchdog_loop())
        self._steal_task = asyncio.create_task(self._work_steal_loop())
        logger.info("Distributed scheduler started")

    async def stop(self) -> None:
        self._running = False
        if self._watchdog_task:
            self._watchdog_task.cancel()
        if self._steal_task:
            self._steal_task.cancel()

    def get_task(self, task_id: str) -> Optional[Task]:
        return self._all_tasks.get(task_id)

    def get_all_tasks(self) -> List[Task]:
        return list(self._all_tasks.values())

    def get_pending_tasks(self) -> List[Task]:
        return [t for t in self._all_tasks.values() if t.status in (TaskStatus.PENDING, TaskStatus.OFFERED)]

    async def submit_task(self, task: Task) -> asyncio.Future[Task]:
        """Submits a task locally; schedules it either for local worker execution or mesh distribution."""
        loop = asyncio.get_running_loop()
        fut: asyncio.Future[Task] = loop.create_future()

        async with self._lock:
            task.origin_node = self.node_id
            task.origin_addr = (self.peer_manager.local_host, self.peer_manager.local_port)
            self._all_tasks[task.task_id] = task
            self._task_futures[task.task_id] = fut

        # If local worker has immediate capacity and no peer discovery is required, execute locally
        if self.worker_pool.has_capacity:
            logger.info(f"Local worker has immediate capacity; executing task {task.task_id} locally")
            asyncio.create_task(self._execute_locally(task))
        else:
            # Announce to mesh or queue locally
            alive_peers = self.peer_manager.get_alive_peers()
            if alive_peers:
                logger.info(f"Local worker busy; announcing task {task.task_id} to mesh ({len(alive_peers)} peers)")
                task.status = TaskStatus.OFFERED
                asyncio.create_task(self._announce_task_to_mesh(task))
            else:
                # No peers; queue for local worker
                logger.info(f"No peers available; queuing task {task.task_id} locally")
                async with self._lock:
                    self._local_pending_queue.append(task)
                asyncio.create_task(self._drain_pending_queue())

        return fut

    async def _execute_locally(self, task: Task) -> None:
        """Runs the task on the local worker pool and finalizes result."""
        async with self._lock:
            task.status = TaskStatus.RUNNING
            task.assigned_node = self.node_id
            task.assigned_addr = (self.peer_manager.local_host, self.peer_manager.local_port)

        result = await self.worker_pool.execute_task(task)
        await self.handle_task_result(result)

    async def _announce_task_to_mesh(self, task: Task) -> None:
        """Broadcasts TASK_ANNOUNCE to alive peers to initiate bidding."""
        if not self.send_message_cb:
            return

        alive_peers = self.peer_manager.get_alive_peers()
        announce_payload = {
            "task": task.to_dict(),
        }

        for peer in alive_peers:
            try:
                await self.send_message_cb(peer.address, "TASK_ANNOUNCE", announce_payload)
            except Exception as e:
                logger.warning(f"Failed sending TASK_ANNOUNCE to {peer.name}: {e}")

        # Wait claim timeout for bids
        await asyncio.sleep(self.claim_timeout)

        # If after claim timeout the task is still OFFERED (no bids won), queue locally or retry announce
        async with self._lock:
            if task.status == TaskStatus.OFFERED:
                if self.worker_pool.has_capacity:
                    asyncio.create_task(self._execute_locally(task))
                else:
                    self._local_pending_queue.append(task)
                    asyncio.create_task(self._drain_pending_queue())

    async def handle_task_bid(
        self,
        task_id: str,
        bidder_id: str,
        bidder_addr: Tuple[str, int],
        capacity: float,
    ) -> bool:
        """Origin node processes incoming bid from a worker. Grants lease if task is unassigned."""
        async with self._lock:
            task = self._all_tasks.get(task_id)
            if not task or task.status != TaskStatus.OFFERED:
                return False

            # Grant lease to this bidder
            now = time.time()
            lease = TaskLease(
                task_id=task_id,
                worker_id=bidder_id,
                worker_addr=bidder_addr,
                granted_at=now,
                expires_at=now + self.lease_ttl,
            )
            self._active_leases[task_id] = lease

            task.status = TaskStatus.RUNNING
            task.assigned_node = bidder_id
            task.assigned_addr = bidder_addr
            task.lease_expiry = lease.expires_at

        # Send lease grant to worker
        if self.send_message_cb:
            grant_payload = {
                "task": task.to_dict(),
                "lease_ttl": self.lease_ttl,
            }
            try:
                await self.send_message_cb(bidder_addr, "TASK_LEASE_GRANT", grant_payload)
                logger.info(f"Granted lease for task {task_id} to worker {bidder_id} at {bidder_addr}")
                return True
            except Exception as e:
                logger.error(f"Failed to deliver lease grant to {bidder_id}: {e}")
                # Rollback lease
                async with self._lock:
                    self._active_leases.pop(task_id, None)
                    task.status = TaskStatus.OFFERED
                return False

        return False

    async def handle_task_heartbeat(self, task_id: str, worker_id: str) -> bool:
        """Origin node renews lease expiration upon receiving worker heartbeat."""
        async with self._lock:
            lease = self._active_leases.get(task_id)
            if lease and lease.worker_id == worker_id:
                now = time.time()
                lease.expires_at = now + self.lease_ttl
                lease.renewals += 1

                task = self._all_tasks.get(task_id)
                if task:
                    task.lease_expiry = lease.expires_at
                return True
        return False

    async def handle_task_result(self, result: TaskResult) -> None:
        """Processes completed task result and resolves client futures."""
        task: Optional[Task] = None
        fut: Optional[asyncio.Future[Task]] = None

        async with self._lock:
            self._active_leases.pop(result.task_id, None)
            task = self._all_tasks.get(result.task_id)

            # If task failed or was cancelled by worker and retries remain, re-dispatch
            if task and result.status in (TaskStatus.FAILED, TaskStatus.CANCELLED) and task.retries < task.max_retries:
                task.retries += 1
                logger.warning(
                    f"Task {task.task_id} {result.status} on worker {result.worker_id}. "
                    f"Retrying attempt {task.retries}/{task.max_retries}..."
                )
                task.status = TaskStatus.OFFERED
                task.assigned_node = None
                task.assigned_addr = None
                if self.worker_pool.has_capacity:
                    asyncio.create_task(self._execute_locally(task))
                else:
                    alive_peers = self.peer_manager.get_alive_peers()
                    if alive_peers:
                        asyncio.create_task(self._announce_task_to_mesh(task))
                    else:
                        self._local_pending_queue.append(task)
                        asyncio.create_task(self._drain_pending_queue())
                return

            if task:
                task.status = result.status
                task.result = result.result
                task.error = result.error
                task.finished_at = time.time()
                task.assigned_node = result.worker_id

            fut = self._task_futures.get(result.task_id)

        if fut and not fut.done() and task:
            fut.set_result(task)

        # Notify pending queue that a worker spot might have opened up
        asyncio.create_task(self._drain_pending_queue())

    async def _drain_pending_queue(self) -> None:
        """Checks if local pending tasks can now be executed or re-announced."""
        while self.worker_pool.has_capacity:
            task: Optional[Task] = None
            async with self._lock:
                if self._local_pending_queue:
                    task = self._local_pending_queue.pop(0)
            if not task:
                break
            await self._execute_locally(task)

    async def _lease_watchdog_loop(self) -> None:
        """Monitors active leases; handles worker failure and initiates task failover."""
        try:
            while self._running:
                await asyncio.sleep(1.0)
                now = time.time()
                expired: List[TaskLease] = []

                async with self._lock:
                    for lease in list(self._active_leases.values()):
                        if now > lease.expires_at:
                            expired.append(lease)

                for lease in expired:
                    await self._recover_expired_lease(lease)
        except asyncio.CancelledError:
            pass

    async def _recover_expired_lease(self, lease: TaskLease) -> None:
        """Recovers a task whose assigned worker stopped heartbeating."""
        async with self._lock:
            self._active_leases.pop(lease.task_id, None)
            task = self._all_tasks.get(lease.task_id)
            if not task or task.is_terminal:
                return

            task.retries += 1
            if task.retries <= task.max_retries:
                logger.warning(
                    f"Lease expired for task {task.task_id} (assigned to {lease.worker_id}). "
                    f"Retrying attempt {task.retries}/{task.max_retries}..."
                )
                task.status = TaskStatus.OFFERED
                task.assigned_node = None
                if self.worker_pool.has_capacity:
                    asyncio.create_task(self._execute_locally(task))
                else:
                    asyncio.create_task(self._announce_task_to_mesh(task))
            else:
                logger.error(f"Task {task.task_id} exceeded max retries after worker failure. Marking FAILED.")
                task.status = TaskStatus.FAILED
                task.error = f"Exceeded max retries ({task.max_retries}); worker {lease.worker_id} died."
                task.finished_at = time.time()
                fut = self._task_futures.get(task.task_id)
                if fut and not fut.done():
                    fut.set_result(task)

    async def _work_steal_loop(self) -> None:
        """Work-stealing daemon: requests work from peers when local capacity is idle."""
        try:
            while self._running:
                await asyncio.sleep(self.work_steal_interval)
                # If idle and have no local queue, attempt to steal from a busy peer
                if self.worker_pool.has_capacity and not self._local_pending_queue:
                    candidates = [p for p in self.peer_manager.get_alive_peers() if p.active_tasks > 0]
                    if candidates and self.send_message_cb:
                        victim = random.choice(candidates)
                        try:
                            await self.send_message_cb(
                                victim.address,
                                "TASK_STEAL_REQ",
                                {"capacity": self.worker_pool.max_workers - self.worker_pool.active_count},
                            )
                        except Exception:
                            pass
        except asyncio.CancelledError:
            pass

    async def handle_steal_request(self, requester_id: str, requester_addr: Tuple[str, int]) -> Optional[Dict[str, Any]]:
        """Handles a work-stealing request by relinquishing a pending task if available."""
        async with self._lock:
            if self._local_pending_queue:
                task = self._local_pending_queue.pop(0)
                logger.info(f"Node {requester_id} stole pending task {task.task_id} from local queue")
                return task.to_dict()
        return None
