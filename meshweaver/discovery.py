"""Peer discovery, membership tracking, UDP LAN beacon, and epidemic gossip anti-entropy."""

from __future__ import annotations
import asyncio
import dataclasses
import json
import logging
import random
import socket
import time
from typing import Any, Callable, Dict, List, Optional, Tuple

logger = logging.getLogger("meshweaver.discovery")


class PeerState:
    ALIVE = "ALIVE"
    SUSPECT = "SUSPECT"
    DEAD = "DEAD"


@dataclasses.dataclass
class PeerInfo:
    """Represents a discovered peer node in the mesh."""
    node_id: str
    name: str
    host: str
    port: int
    state: str = PeerState.ALIVE
    last_seen: float = dataclasses.field(default_factory=time.time)
    heartbeat_seq: int = 0
    latency_ms: float = 0.0
    active_tasks: int = 0
    max_workers: int = 4
    tags: List[str] = dataclasses.field(default_factory=list)

    @property
    def address(self) -> Tuple[str, int]:
        return (self.host, self.port)

    @property
    def capacity(self) -> float:
        """Available capacity ratio [0.0, 1.0]."""
        if self.max_workers <= 0:
            return 0.0
        free = max(0, self.max_workers - self.active_tasks)
        return free / self.max_workers

    def to_dict(self) -> Dict[str, Any]:
        return {
            "node_id": self.node_id,
            "name": self.name,
            "host": self.host,
            "port": self.port,
            "state": self.state,
            "last_seen": self.last_seen,
            "heartbeat_seq": self.heartbeat_seq,
            "latency_ms": round(self.latency_ms, 2),
            "active_tasks": self.active_tasks,
            "max_workers": self.max_workers,
            "capacity": round(self.capacity, 2),
            "tags": self.tags,
        }

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> PeerInfo:
        return cls(
            node_id=data["node_id"],
            name=data.get("name", data["node_id"]),
            host=data["host"],
            port=int(data["port"]),
            state=data.get("state", PeerState.ALIVE),
            last_seen=float(data.get("last_seen", time.time())),
            heartbeat_seq=int(data.get("heartbeat_seq", 0)),
            latency_ms=float(data.get("latency_ms", 0.0)),
            active_tasks=int(data.get("active_tasks", 0)),
            max_workers=int(data.get("max_workers", 4)),
            tags=data.get("tags", []),
        )


class PeerManager:
    """Manages the cluster membership table and gossip state transitions."""

    def __init__(
        self,
        local_id: str,
        local_name: str,
        local_host: str,
        local_port: int,
        suspect_timeout: float = 6.0,
        dead_timeout: float = 15.0,
        tags: Optional[List[str]] = None,
    ) -> None:
        self.local_id = local_id
        self.local_name = local_name
        self.local_host = local_host
        self.local_port = local_port
        self.suspect_timeout = suspect_timeout
        self.dead_timeout = dead_timeout
        self.tags = tags or []

        self._peers: Dict[str, PeerInfo] = {}
        self._lock = asyncio.Lock()
        self.heartbeat_seq = 0

    def get_peer(self, node_id: str) -> Optional[PeerInfo]:
        return self._peers.get(node_id)

    def get_all_peers(self) -> List[PeerInfo]:
        return list(self._peers.values())

    def get_alive_peers(self) -> List[PeerInfo]:
        return [p for p in self._peers.values() if p.state == PeerState.ALIVE]

    def get_random_peers(self, count: int, state: Optional[str] = PeerState.ALIVE) -> List[PeerInfo]:
        """Picks up to `count` random peers, optionally filtered by state."""
        candidates = [p for p in self._peers.values() if state is None or p.state == state]
        if not candidates:
            return []
        return random.sample(candidates, min(count, len(candidates)))

    async def update_or_add_peer(
        self,
        node_id: str,
        name: str,
        host: str,
        port: int,
        heartbeat_seq: int = 0,
        active_tasks: int = 0,
        max_workers: int = 4,
        latency_ms: Optional[float] = None,
        tags: Optional[List[str]] = None,
    ) -> PeerInfo:
        """Registers or updates peer state upon receiving message/heartbeat."""
        if node_id == self.local_id:
            return None  # type: ignore

        async with self._lock:
            peer = self._peers.get(node_id)
            now = time.time()
            if peer is None:
                peer = PeerInfo(
                    node_id=node_id,
                    name=name,
                    host=host,
                    port=port,
                    state=PeerState.ALIVE,
                    last_seen=now,
                    heartbeat_seq=heartbeat_seq,
                    latency_ms=latency_ms or 0.0,
                    active_tasks=active_tasks,
                    max_workers=max_workers,
                    tags=tags or [],
                )
                self._peers[node_id] = peer
                logger.info(f"Discovered new peer {name} ({node_id}) at {host}:{port}")
            else:
                # Update existing peer
                peer.name = name
                peer.host = host
                peer.port = port
                peer.last_seen = now
                peer.state = PeerState.ALIVE
                if heartbeat_seq > peer.heartbeat_seq:
                    peer.heartbeat_seq = heartbeat_seq
                peer.active_tasks = active_tasks
                peer.max_workers = max_workers
                if latency_ms is not None:
                    peer.latency_ms = latency_ms
                if tags is not None:
                    peer.tags = tags

            return peer

    async def mark_suspect(self, node_id: str) -> None:
        async with self._lock:
            peer = self._peers.get(node_id)
            if peer and peer.state == PeerState.ALIVE:
                peer.state = PeerState.SUSPECT
                logger.warning(f"Peer {peer.name} ({node_id}) marked SUSPECT (unresponsive)")

    async def mark_dead(self, node_id: str) -> None:
        async with self._lock:
            peer = self._peers.get(node_id)
            if peer and peer.state != PeerState.DEAD:
                peer.state = PeerState.DEAD
                logger.warning(f"Peer {peer.name} ({node_id}) marked DEAD")

    async def remove_peer(self, node_id: str) -> Optional[PeerInfo]:
        async with self._lock:
            return self._peers.pop(node_id, None)

    async def evaluate_health(self) -> None:
        """Audits peer timeouts to update states from ALIVE -> SUSPECT -> DEAD -> PRUNED."""
        now = time.time()
        to_prune: List[str] = []

        async with self._lock:
            for node_id, peer in self._peers.items():
                elapsed = now - peer.last_seen
                if elapsed > self.dead_timeout:
                    if peer.state != PeerState.DEAD:
                        peer.state = PeerState.DEAD
                        logger.warning(f"Peer {peer.name} marked DEAD after {elapsed:.1f}s")
                    # Prune after 2x dead timeout
                    if elapsed > (self.dead_timeout * 2):
                        to_prune.append(node_id)
                elif elapsed > self.suspect_timeout and peer.state == PeerState.ALIVE:
                    peer.state = PeerState.SUSPECT
                    logger.warning(f"Peer {peer.name} marked SUSPECT after {elapsed:.1f}s")

            for node_id in to_prune:
                p = self._peers.pop(node_id, None)
                if p:
                    logger.info(f"Pruned dead peer {p.name} ({node_id}) from membership")

    def export_digest(self) -> List[Dict[str, Any]]:
        """Exports membership summary for gossip anti-entropy exchange."""
        return [
            {
                "node_id": p.node_id,
                "name": p.name,
                "host": p.host,
                "port": p.port,
                "state": p.state,
                "heartbeat_seq": p.heartbeat_seq,
                "last_seen": p.last_seen,
                "active_tasks": p.active_tasks,
                "max_workers": p.max_workers,
                "tags": p.tags,
            }
            for p in self._peers.values()
        ]

    async def merge_digest(self, remote_digest: List[Dict[str, Any]]) -> None:
        """Merges a remote gossip digest into the local membership table."""
        now = time.time()
        for item in remote_digest:
            remote_id = item.get("node_id")
            if not remote_id or remote_id == self.local_id:
                continue

            async with self._lock:
                peer = self._peers.get(remote_id)
                if peer is None:
                    # Only add if it wasn't reported DEAD
                    if item.get("state") != PeerState.DEAD:
                        self._peers[remote_id] = PeerInfo.from_dict(item)
                        logger.info(f"Learned about peer {item.get('name')} from gossip")
                else:
                    # Update if remote has higher sequence number
                    if item.get("heartbeat_seq", 0) > peer.heartbeat_seq:
                        peer.heartbeat_seq = item["heartbeat_seq"]
                        peer.state = item.get("state", PeerState.ALIVE)
                        peer.active_tasks = item.get("active_tasks", peer.active_tasks)
                        peer.max_workers = item.get("max_workers", peer.max_workers)
                        if item.get("state") == PeerState.ALIVE:
                            peer.last_seen = now


class UDPBeaconProtocol(asyncio.DatagramProtocol):
    """Async UDP Protocol for receiving discovery beacons."""

    def __init__(self, on_beacon_cb: Callable[[Dict[str, Any]], None], local_id: str) -> None:
        self.on_beacon_cb = on_beacon_cb
        self.local_id = local_id

    def datagram_received(self, data: bytes, addr: Tuple[str, int]) -> None:
        try:
            message = json.loads(data.decode("utf-8"))
            if message.get("node_id") != self.local_id:
                self.on_beacon_cb(message)
        except Exception:
            pass


class UDPBeacon:
    """Broadcasts node identity over UDP LAN and listens for peer beacons."""

    def __init__(
        self,
        node_id: str,
        name: str,
        tcp_port: int,
        udp_port: int = 9099,
        broadcast_interval: float = 3.0,
        on_discovered: Optional[Callable[[Dict[str, Any]], None]] = None,
    ) -> None:
        self.node_id = node_id
        self.name = name
        self.tcp_port = tcp_port
        self.udp_port = udp_port
        self.broadcast_interval = broadcast_interval
        self.on_discovered = on_discovered

        self._transport: Optional[asyncio.DatagramTransport] = None
        self._running = False
        self._broadcast_task: Optional[asyncio.Task] = None

    async def start(self) -> None:
        self._running = True
        loop = asyncio.get_running_loop()

        # Create receiving UDP socket
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        if hasattr(socket, "SO_REUSEPORT"):
            try:
                sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEPORT, 1)  # type: ignore
            except Exception:
                pass
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
        sock.setblocking(False)

        try:
            sock.bind(("", self.udp_port))
            transport, _ = await loop.create_datagram_endpoint(
                lambda: UDPBeaconProtocol(self._handle_beacon, self.node_id),
                sock=sock,
            )
            self._transport = transport
            self._broadcast_task = asyncio.create_task(self._broadcast_loop())
            logger.info(f"UDP Discovery beacon listening on port {self.udp_port}")
        except Exception as e:
            logger.warning(f"Could not bind UDP beacon port {self.udp_port}: {e}. UDP LAN discovery disabled.")
            sock.close()

    def _handle_beacon(self, data: Dict[str, Any]) -> None:
        if self.on_discovered:
            self.on_discovered(data)

    async def _broadcast_loop(self) -> None:
        """Periodically broadcast discovery message to 255.255.255.255."""
        # Use a dedicated broadcast sender socket
        sender_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sender_sock.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
        sender_sock.setblocking(False)

        payload = json.dumps({
            "type": "MESHWEAVER_BEACON",
            "node_id": self.node_id,
            "name": self.name,
            "tcp_port": self.tcp_port,
        }).encode("utf-8")

        broadcast_addrs = [("255.255.255.255", self.udp_port), ("127.0.0.1", self.udp_port)]

        try:
            while self._running:
                for addr in broadcast_addrs:
                    try:
                        sender_sock.sendto(payload, addr)
                    except Exception:
                        pass
                await asyncio.sleep(self.broadcast_interval)
        except asyncio.CancelledError:
            pass
        finally:
            sender_sock.close()

    async def stop(self) -> None:
        self._running = False
        if self._broadcast_task:
            self._broadcast_task.cancel()
            try:
                await self._broadcast_task
            except asyncio.CancelledError:
                pass
        if self._transport:
            self._transport.close()
