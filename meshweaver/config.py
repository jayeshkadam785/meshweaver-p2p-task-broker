"""Configuration parameters for MeshWeaver nodes and clusters."""

from __future__ import annotations
import dataclasses
import os
import socket
import uuid
from typing import List, Tuple, Optional


def get_default_host() -> str:
    """Best effort detection of a reachable local IPv4 address."""
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
            s.connect(("8.8.8.8", 80))
            return s.getsockname()[0]
    except Exception:
        return "127.0.0.1"


@dataclasses.dataclass
class NodeConfig:
    """Configuration options for a MeshWeaver node."""
    # Node identity
    node_id: str = dataclasses.field(default_factory=lambda: f"node-{uuid.uuid4().hex[:8]}")
    name: Optional[str] = None
    tags: List[str] = dataclasses.field(default_factory=list)

    # Networking
    host: str = "127.0.0.1"
    tcp_port: int = 9000
    seeds: List[Tuple[str, int]] = dataclasses.field(default_factory=list)

    # UDP Discovery
    enable_udp_discovery: bool = True
    udp_port: int = 9099
    udp_broadcast_interval: float = 3.0

    # Anti-Entropy Gossip
    gossip_interval: float = 1.5
    gossip_fanout: int = 3
    heartbeat_interval: float = 2.0
    suspect_timeout: float = 6.0
    dead_timeout: float = 15.0

    # Task Execution & Scheduling
    max_workers: int = 4
    lease_ttl: float = 10.0
    lease_renewal_interval: float = 3.0
    task_claim_timeout: float = 2.0
    work_steal_interval: float = 2.5
    max_retries: int = 3

    # Security
    cluster_secret: Optional[str] = None

    # Embedded Web Dashboard
    dashboard_enabled: bool = False
    dashboard_host: str = "127.0.0.1"
    dashboard_port: int = 8080

    def __post_init__(self) -> None:
        if self.name is None:
            self.name = self.node_id
        # Allow environment override for cluster secret
        if self.cluster_secret is None and "MESHWEAVER_SECRET" in os.environ:
            self.cluster_secret = os.environ["MESHWEAVER_SECRET"]

    @property
    def address(self) -> Tuple[str, int]:
        return (self.host, self.tcp_port)

    @classmethod
    def from_dict(cls, data: dict) -> NodeConfig:
        seeds_raw = data.get("seeds", [])
        seeds: List[Tuple[str, int]] = []
        for item in seeds_raw:
            if isinstance(item, str):
                parts = item.split(":")
                seeds.append((parts[0], int(parts[1])))
            elif isinstance(item, (list, tuple)) and len(item) == 2:
                seeds.append((str(item[0]), int(item[1])))
        data_copy = dict(data)
        data_copy["seeds"] = seeds
        return cls(**{k: v for k, v in data_copy.items() if hasattr(cls, k)})
