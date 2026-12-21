"""Programmatic Python Client SDK for submitting and tracking tasks on a MeshWeaver cluster."""

from __future__ import annotations
import asyncio
import logging
from typing import Any, Dict, List, Optional, Tuple

from .protocol import (
    MsgType,
    create_envelope,
    read_frame,
    write_frame,
)
from .task import Task, TaskStatus

logger = logging.getLogger("meshweaver.client")


class MeshClient:
    """Async client interface for interacting with a MeshWeaver node."""

    def __init__(
        self,
        host: str = "127.0.0.1",
        port: int = 9000,
        cluster_secret: Optional[str] = None,
        timeout: float = 30.0,
    ) -> None:
        self.host = host
        self.port = port
        self.cluster_secret = cluster_secret
        self.timeout = timeout
        self.client_id = f"client-{id(self):x}"

    async def __aenter__(self) -> MeshClient:
        return self

    async def __aexit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        pass

    async def _send_request(self, msg_type: str, payload: Dict[str, Any]) -> Dict[str, Any]:
        """Sends a request frame and awaits response envelope."""
        envelope = create_envelope(
            msg_type=msg_type,
            sender_id=self.client_id,
            sender_addr=("127.0.0.1", 0),
            payload=payload,
            secret=self.cluster_secret,
        )

        reader, writer = await asyncio.wait_for(
            asyncio.open_connection(self.host, self.port),
            timeout=self.timeout,
        )
        try:
            await write_frame(writer, envelope)
            resp = await asyncio.wait_for(
                read_frame(reader, secret=self.cluster_secret),
                timeout=self.timeout,
            )
            return resp
        finally:
            writer.close()
            try:
                await writer.wait_closed()
            except Exception:
                pass

    async def submit(
        self,
        name: str,
        args: Optional[List[Any]] = None,
        kwargs: Optional[Dict[str, Any]] = None,
        timeout: float = 60.0,
        tags: Optional[List[str]] = None,
    ) -> Task:
        """Submits a task and awaits its full completion across the mesh."""
        task = Task(
            name=name,
            args=args or [],
            kwargs=kwargs or {},
            timeout=timeout,
            tags=tags or [],
        )

        resp = await self._send_request(
            MsgType.CLIENT_SUBMIT,
            {"task": task.to_dict(), "wait": True},
        )
        payload = resp.get("payload", {})
        return Task.from_dict(payload)

    async def submit_async(
        self,
        name: str,
        args: Optional[List[Any]] = None,
        kwargs: Optional[Dict[str, Any]] = None,
        timeout: float = 60.0,
        tags: Optional[List[str]] = None,
    ) -> str:
        """Submits a task asynchronously without waiting, returning its unique task_id."""
        task = Task(
            name=name,
            args=args or [],
            kwargs=kwargs or {},
            timeout=timeout,
            tags=tags or [],
        )

        resp = await self._send_request(
            MsgType.CLIENT_SUBMIT,
            {"task": task.to_dict(), "wait": False},
        )
        payload = resp.get("payload", {})
        return payload.get("task_id", task.task_id)

    async def get_task(self, task_id: str) -> Optional[Task]:
        """Queries the status and result of a task by its task_id."""
        resp = await self._send_request(
            MsgType.CLIENT_QUERY,
            {"query": "task", "task_id": task_id},
        )
        data = resp.get("payload", {}).get("data")
        return Task.from_dict(data) if data else None

    async def get_cluster_status(self) -> Dict[str, Any]:
        """Retrieves full cluster topology, peers, and execution metrics."""
        resp = await self._send_request(
            MsgType.CLIENT_QUERY,
            {"query": "status"},
        )
        return resp.get("payload", {}).get("data", {})
