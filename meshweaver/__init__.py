"""MeshWeaver: Zero-Dependency P2P Async Task Broker in Pure Python."""

__version__ = "0.1.0"

from .config import NodeConfig
from .node import MeshNode
from .client import MeshClient
from .task import Task, TaskStatus, TaskResult, TaskRegistry
from .discovery import PeerInfo, PeerState

__all__ = [
    "MeshNode",
    "MeshClient",
    "NodeConfig",
    "Task",
    "TaskStatus",
    "TaskResult",
    "TaskRegistry",
    "PeerInfo",
    "PeerState",
]
