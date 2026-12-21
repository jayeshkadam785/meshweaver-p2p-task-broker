"""Core MeshNode daemon: coordinates networking, peer gossip, task distribution, and worker execution."""

from __future__ import annotations
import asyncio
import logging
import time
from typing import Any, Callable, Dict, List, Optional, Tuple

from .config import NodeConfig
from .discovery import PeerManager, PeerInfo, PeerState, UDPBeacon
from .protocol import (
    MsgType,
    create_envelope,
    read_frame,
    write_frame,
    ProtocolError,
)
from .task import Task, TaskRegistry, TaskResult, TaskStatus
from .worker import WorkerPool
from .scheduler import DistributedScheduler
from .dashboard import DashboardServer

logger = logging.getLogger("meshweaver.node")


class MeshNode:
    """A self-contained peer in the MeshWeaver distributed task execution mesh."""

    def __init__(self, config: Optional[NodeConfig] = None) -> None:
        self.config = config or NodeConfig()
        self.registry = TaskRegistry()

        self.peer_manager = PeerManager(
            local_id=self.config.node_id,
            local_name=self.config.name or self.config.node_id,
            local_host=self.config.host,
            local_port=self.config.tcp_port,
            suspect_timeout=self.config.suspect_timeout,
            dead_timeout=self.config.dead_timeout,
            tags=self.config.tags,
        )

        self.worker_pool = WorkerPool(
            node_id=self.config.node_id,
            registry=self.registry,
            max_workers=self.config.max_workers,
            heartbeat_callback=self._send_task_heartbeat,
            heartbeat_interval=self.config.lease_renewal_interval,
        )

        self.scheduler = DistributedScheduler(
            node_id=self.config.node_id,
            peer_manager=self.peer_manager,
            worker_pool=self.worker_pool,
            lease_ttl=self.config.lease_ttl,
            claim_timeout=self.config.task_claim_timeout,
            work_steal_interval=self.config.work_steal_interval,
            send_message_cb=self.send_message,
        )

        self.udp_beacon: Optional[UDPBeacon] = None
        if self.config.enable_udp_discovery:
            self.udp_beacon = UDPBeacon(
                node_id=self.config.node_id,
                name=self.config.name or self.config.node_id,
                tcp_port=self.config.tcp_port,
                udp_port=self.config.udp_port,
                broadcast_interval=self.config.udp_broadcast_interval,
                on_discovered=self._on_udp_peer_discovered,
            )

        self.dashboard: Optional[DashboardServer] = None
        if self.config.dashboard_enabled:
            self.dashboard = DashboardServer(
                host=self.config.dashboard_host,
                port=self.config.dashboard_port,
                get_status_cb=self.get_cluster_status,
                submit_task_cb=self.submit_task_async,
            )

        self._tcp_server: Optional[asyncio.Server] = None
        self._running = False
        self._gossip_task: Optional[asyncio.Task] = None
        self._tasks: List[asyncio.Task] = []

    async def start(self) -> None:
        """Starts the node, networking, discovery, and worker subsystems."""
        self._running = True
        logger.info(f"Starting MeshWeaver Node '{self.config.name}' [{self.config.node_id}] on {self.config.host}:{self.config.tcp_port}")

        # Start TCP server
        self._tcp_server = await asyncio.start_server(
            self._handle_tcp_connection,
            self.config.host,
            self.config.tcp_port,
        )

        # Start scheduler
        await self.scheduler.start()

        # Start UDP discovery beacon
        if self.udp_beacon:
            await self.udp_beacon.start()

        # Start Dashboard if enabled
        if self.dashboard:
            await self.dashboard.start()

        # Connect to static seeds
        for seed_host, seed_port in self.config.seeds:
            if (seed_host, seed_port) != (self.config.host, self.config.tcp_port):
                asyncio.create_task(self._bootstrap_seed(seed_host, seed_port))

        # Start background gossip and heartbeat loop
        self._gossip_task = asyncio.create_task(self._gossip_loop())
        logger.info("MeshNode initialized and operational")

    async def stop(self) -> None:
        """Gracefully terminates node operation and notifies peers."""
        if not self._running:
            return
        logger.info(f"Shutting down MeshNode {self.config.name}...")
        self._running = False

        # Broadcast LEAVE to peers
        alive_peers = self.peer_manager.get_alive_peers()
        leave_coros = [
            self.send_message(p.address, MsgType.LEAVE, {"node_id": self.config.node_id})
            for p in alive_peers
        ]
        if leave_coros:
            await asyncio.gather(*leave_coros, return_exceptions=True)

        if self._gossip_task:
            self._gossip_task.cancel()

        if self.udp_beacon:
            await self.udp_beacon.stop()

        if self.dashboard:
            await self.dashboard.stop()

        await self.scheduler.stop()
        await self.worker_pool.shutdown()

        if self._tcp_server:
            self._tcp_server.close()
            await self._tcp_server.wait_closed()

        logger.info("MeshNode stopped cleanly")

    async def send_message(
        self,
        target_addr: Tuple[str, int],
        msg_type: str,
        payload: Dict[str, Any],
    ) -> Optional[Dict[str, Any]]:
        """Sends a framed message to a peer over TCP."""
        envelope = create_envelope(
            msg_type=msg_type,
            sender_id=self.config.node_id,
            sender_addr=(self.config.host, self.config.tcp_port),
            payload=payload,
            secret=self.config.cluster_secret,
        )

        try:
            reader, writer = await asyncio.wait_for(
                asyncio.open_connection(target_addr[0], target_addr[1]),
                timeout=3.0,
            )
            await write_frame(writer, envelope)

            # Certain message types expect an immediate response frame
            response = None
            if msg_type in (MsgType.HELLO, MsgType.PING, MsgType.GOSSIP_SYNC, MsgType.TASK_STEAL_REQ, MsgType.CLIENT_SUBMIT, MsgType.CLIENT_QUERY):
                response = await asyncio.wait_for(
                    read_frame(reader, secret=self.config.cluster_secret),
                    timeout=5.0,
                )

            writer.close()
            await writer.wait_closed()
            return response
        except Exception as e:
            logger.debug(f"Failed sending {msg_type} to {target_addr}: {e}")
            return None

    async def _handle_tcp_connection(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        """Handles incoming TCP connection from peer or client."""
        client_addr = writer.get_extra_info("peername")
        try:
            envelope = await read_frame(reader, secret=self.config.cluster_secret)
            msg_type = envelope.get("type")
            sender_id = envelope.get("sender_id", "")
            sender_addr_list = envelope.get("sender_addr", list(client_addr))
            sender_addr = (str(sender_addr_list[0]), int(sender_addr_list[1]))
            payload = envelope.get("payload", {})

            response_envelope: Optional[Dict[str, Any]] = None

            if msg_type == MsgType.HELLO:
                await self.peer_manager.update_or_add_peer(
                    node_id=sender_id,
                    name=payload.get("name", sender_id),
                    host=sender_addr[0],
                    port=sender_addr[1],
                    heartbeat_seq=payload.get("heartbeat_seq", 0),
                    active_tasks=payload.get("active_tasks", 0),
                    max_workers=payload.get("max_workers", 4),
                    tags=payload.get("tags", []),
                )
                response_envelope = create_envelope(
                    msg_type=MsgType.HELLO_ACK,
                    sender_id=self.config.node_id,
                    sender_addr=(self.config.host, self.config.tcp_port),
                    payload={
                        "name": self.config.name,
                        "digest": self.peer_manager.export_digest(),
                        "active_tasks": self.worker_pool.active_count,
                        "max_workers": self.worker_pool.max_workers,
                    },
                    secret=self.config.cluster_secret,
                )

            elif msg_type == MsgType.PING:
                response_envelope = create_envelope(
                    msg_type=MsgType.PONG,
                    sender_id=self.config.node_id,
                    sender_addr=(self.config.host, self.config.tcp_port),
                    payload={"time": time.time()},
                    secret=self.config.cluster_secret,
                )

            elif msg_type == MsgType.GOSSIP_SYNC:
                # Merge incoming peer digest
                await self.peer_manager.merge_digest(payload.get("digest", []))
                # Update sender stats
                await self.peer_manager.update_or_add_peer(
                    node_id=sender_id,
                    name=payload.get("name", sender_id),
                    host=sender_addr[0],
                    port=sender_addr[1],
                    heartbeat_seq=payload.get("heartbeat_seq", 0),
                    active_tasks=payload.get("active_tasks", 0),
                    max_workers=payload.get("max_workers", 4),
                )
                response_envelope = create_envelope(
                    msg_type=MsgType.GOSSIP_SYNC,
                    sender_id=self.config.node_id,
                    sender_addr=(self.config.host, self.config.tcp_port),
                    payload={
                        "name": self.config.name,
                        "digest": self.peer_manager.export_digest(),
                        "active_tasks": self.worker_pool.active_count,
                        "max_workers": self.worker_pool.max_workers,
                    },
                    secret=self.config.cluster_secret,
                )

            elif msg_type == MsgType.TASK_ANNOUNCE:
                # A peer is offering work! Check if we have capacity to bid
                task_dict = payload.get("task", {})
                task_id = task_dict.get("task_id")
                if self.worker_pool.has_capacity and task_id:
                    free_ratio = (self.worker_pool.max_workers - self.worker_pool.active_count) / self.worker_pool.max_workers
                    asyncio.create_task(self.send_message(
                        sender_addr,
                        MsgType.TASK_BID,
                        {
                            "task_id": task_id,
                            "bidder_id": self.config.node_id,
                            "bidder_addr": [self.config.host, self.config.tcp_port],
                            "capacity": free_ratio,
                        }
                    ))

            elif msg_type == MsgType.TASK_BID:
                task_id = payload.get("task_id")
                bidder_id = payload.get("bidder_id")
                b_addr_raw = payload.get("bidder_addr")
                bidder_addr = (str(b_addr_raw[0]), int(b_addr_raw[1]))
                capacity = float(payload.get("capacity", 1.0))
                await self.scheduler.handle_task_bid(task_id, bidder_id, bidder_addr, capacity)

            elif msg_type == MsgType.TASK_LEASE_GRANT:
                # We won the auction! Execute task locally
                task_data = payload.get("task")
                if task_data:
                    task = Task.from_dict(task_data)
                    asyncio.create_task(self._execute_remote_leased_task(task))

            elif msg_type == MsgType.TASK_HEARTBEAT:
                task_id = payload.get("task_id")
                await self.scheduler.handle_task_heartbeat(task_id, sender_id)

            elif msg_type == MsgType.TASK_RESULT:
                res_data = payload.get("result")
                if res_data:
                    result = TaskResult.from_dict(res_data)
                    await self.scheduler.handle_task_result(result)

            elif msg_type == MsgType.TASK_STEAL_REQ:
                stolen_task = await self.scheduler.handle_steal_request(sender_id, sender_addr)
                response_envelope = create_envelope(
                    msg_type=MsgType.TASK_STEAL_RESP,
                    sender_id=self.config.node_id,
                    sender_addr=(self.config.host, self.config.tcp_port),
                    payload={"task": stolen_task},
                    secret=self.config.cluster_secret,
                )

            elif msg_type == MsgType.CLIENT_SUBMIT:
                task_data = payload.get("task", {})
                task = Task.from_dict(task_data)
                fut = await self.scheduler.submit_task(task)
                # Wait for completion or return submitted ID
                wait_result = payload.get("wait", True)
                if wait_result:
                    try:
                        completed_task = await asyncio.wait_for(fut, timeout=task.timeout + 10.0)
                        resp_data = completed_task.to_dict()
                    except asyncio.TimeoutError:
                        resp_data = {"status": TaskStatus.TIMED_OUT, "error": "Client timeout waiting for task"}
                else:
                    resp_data = {"task_id": task.task_id, "status": TaskStatus.PENDING}

                response_envelope = create_envelope(
                    msg_type=MsgType.CLIENT_QUERY_RESP,
                    sender_id=self.config.node_id,
                    sender_addr=(self.config.host, self.config.tcp_port),
                    payload=resp_data,
                    secret=self.config.cluster_secret,
                )

            elif msg_type == MsgType.CLIENT_QUERY:
                query_type = payload.get("query")
                if query_type == "status":
                    resp_data = self.get_cluster_status()
                elif query_type == "task":
                    t = self.scheduler.get_task(payload.get("task_id", ""))
                    resp_data = t.to_dict() if t else None
                else:
                    resp_data = {}

                response_envelope = create_envelope(
                    msg_type=MsgType.CLIENT_QUERY_RESP,
                    sender_id=self.config.node_id,
                    sender_addr=(self.config.host, self.config.tcp_port),
                    payload={"data": resp_data},
                    secret=self.config.cluster_secret,
                )

            elif msg_type == MsgType.LEAVE:
                await self.peer_manager.mark_dead(sender_id)

            if response_envelope:
                await write_frame(writer, response_envelope)

        except Exception as e:
            logger.debug(f"Error handling connection from {client_addr}: {e}")
        finally:
            writer.close()
            try:
                await writer.wait_closed()
            except Exception:
                pass

    async def _execute_remote_leased_task(self, task: Task) -> None:
        """Executes a task leased from a remote node and reports result back."""
        result = await self.worker_pool.execute_task(task)
        # Deliver result back to task origin
        if task.origin_addr:
            try:
                await self.send_message(
                    task.origin_addr,
                    MsgType.TASK_RESULT,
                    {"result": result.to_dict()},
                )
            except Exception as e:
                logger.error(f"Failed delivering result for task {task.task_id} to origin {task.origin_addr}: {e}")

    async def _send_task_heartbeat(self, task: Task) -> None:
        """Sends periodic lease heartbeat to task origin node."""
        if task.origin_addr:
            await self.send_message(
                task.origin_addr,
                MsgType.TASK_HEARTBEAT,
                {"task_id": task.task_id},
            )

    def _on_udp_peer_discovered(self, beacon: Dict[str, Any]) -> None:
        """Invoked when UDP beacon discovers an unfamiliar peer on the LAN."""
        peer_id = beacon.get("node_id")
        peer_name = beacon.get("name", peer_id)
        tcp_port = beacon.get("tcp_port")

        if peer_id and tcp_port and not self.peer_manager.get_peer(peer_id):
            # Attempt TCP bootstrap connection to 127.0.0.1 or local network
            asyncio.create_task(self._bootstrap_seed("127.0.0.1", tcp_port))

    async def _bootstrap_seed(self, host: str, port: int) -> None:
        """Sends HELLO to a seed node to exchange cluster membership."""
        try:
            resp = await self.send_message(
                (host, port),
                MsgType.HELLO,
                {
                    "name": self.config.name,
                    "heartbeat_seq": self.peer_manager.heartbeat_seq,
                    "active_tasks": self.worker_pool.active_count,
                    "max_workers": self.worker_pool.max_workers,
                    "tags": self.config.tags,
                },
            )
            if resp and resp.get("payload"):
                payload = resp["payload"]
                await self.peer_manager.update_or_add_peer(
                    node_id=resp["sender_id"],
                    name=payload.get("name", resp["sender_id"]),
                    host=host,
                    port=port,
                    active_tasks=payload.get("active_tasks", 0),
                    max_workers=payload.get("max_workers", 4),
                )
                if "digest" in payload:
                    await self.peer_manager.merge_digest(payload["digest"])
                logger.info(f"Successfully bootstrapped with seed {host}:{port}")
        except Exception as e:
            logger.debug(f"Could not connect to seed {host}:{port}: {e}")

    async def _gossip_loop(self) -> None:
        """Anti-entropy epidemic gossip loop and failure detector."""
        try:
            while self._running:
                await asyncio.sleep(self.config.gossip_interval)
                self.peer_manager.heartbeat_seq += 1

                # Select k random peers to gossip with
                targets = self.peer_manager.get_random_peers(self.config.gossip_fanout)
                for peer in targets:
                    start_t = time.perf_counter()
                    resp = await self.send_message(
                        peer.address,
                        MsgType.GOSSIP_SYNC,
                        {
                            "name": self.config.name,
                            "heartbeat_seq": self.peer_manager.heartbeat_seq,
                            "active_tasks": self.worker_pool.active_count,
                            "max_workers": self.worker_pool.max_workers,
                            "digest": self.peer_manager.export_digest(),
                        },
                    )
                    latency = (time.perf_counter() - start_t) * 1000
                    if resp and resp.get("payload"):
                        payload = resp["payload"]
                        await self.peer_manager.update_or_add_peer(
                            node_id=peer.node_id,
                            name=peer.name,
                            host=peer.host,
                            port=peer.port,
                            latency_ms=latency,
                            active_tasks=payload.get("active_tasks", 0),
                            max_workers=payload.get("max_workers", 4),
                        )
                        if "digest" in payload:
                            await self.peer_manager.merge_digest(payload["digest"])
                    else:
                        await self.peer_manager.mark_suspect(peer.node_id)

                # Audit health and timeout transitions
                await self.peer_manager.evaluate_health()
        except asyncio.CancelledError:
            pass

    async def submit_task_async(self, name: str, args: List[Any], kwargs: Dict[str, Any]) -> str:
        """Submits a task programmatically and returns its task_id."""
        task = Task(name=name, args=args, kwargs=kwargs)
        await self.scheduler.submit_task(task)
        return task.task_id

    def get_cluster_status(self) -> Dict[str, Any]:
        """Provides cluster-wide state snapshot for monitoring and dashboard."""
        all_tasks = self.scheduler.get_all_tasks()
        alive_peers = self.peer_manager.get_alive_peers()
        total_workers = self.worker_pool.max_workers + sum(p.max_workers for p in alive_peers)
        active_workers = self.worker_pool.active_count + sum(p.active_tasks for p in alive_peers)
        capacity_ratio = max(0.0, (total_workers - active_workers) / total_workers) if total_workers > 0 else 1.0

        return {
            "local": {
                "node_id": self.config.node_id,
                "name": self.config.name,
                "host": self.config.host,
                "port": self.config.tcp_port,
            },
            "peers": [p.to_dict() for p in self.peer_manager.get_all_peers()],
            "tasks": [t.to_dict() for t in all_tasks[-50:]],  # Most recent 50
            "stats": {
                "active_tasks": self.worker_pool.active_count,
                "max_workers": self.worker_pool.max_workers,
                "tasks_executed": self.worker_pool.tasks_executed,
                "tasks_succeeded": self.worker_pool.tasks_succeeded,
                "tasks_failed": self.worker_pool.tasks_failed,
                "capacity_ratio": capacity_ratio,
            },
        }
