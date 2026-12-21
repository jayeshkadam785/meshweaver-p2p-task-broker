"""Wire framing, message envelope, serialization, and HMAC verification."""

from __future__ import annotations
import asyncio
import hashlib
import hmac
import json
import struct
import time
import uuid
from typing import Any, Dict, Optional, Tuple


class ProtocolError(Exception):
    """Raised when protocol encoding, decoding, or verification fails."""
    pass


class FrameTooLargeError(ProtocolError):
    """Raised when an incoming frame exceeds the maximum allowed size."""
    pass


class AuthenticationError(ProtocolError):
    """Raised when HMAC signature verification fails."""
    pass


class ConnectionClosedError(ProtocolError):
    """Raised when the connection is closed prematurely."""
    pass


# Standard Message Types
class MsgType:
    HELLO = "HELLO"
    HELLO_ACK = "HELLO_ACK"
    PING = "PING"
    PONG = "PONG"
    GOSSIP_SYNC = "GOSSIP_SYNC"
    TASK_ANNOUNCE = "TASK_ANNOUNCE"
    TASK_BID = "TASK_BID"
    TASK_LEASE_GRANT = "TASK_LEASE_GRANT"
    TASK_HEARTBEAT = "TASK_HEARTBEAT"
    TASK_RESULT = "TASK_RESULT"
    TASK_STEAL_REQ = "TASK_STEAL_REQ"
    TASK_STEAL_RESP = "TASK_STEAL_RESP"
    CLIENT_SUBMIT = "CLIENT_SUBMIT"
    CLIENT_QUERY = "CLIENT_QUERY"
    CLIENT_QUERY_RESP = "CLIENT_QUERY_RESP"
    LEAVE = "LEAVE"


# Maximum frame size allowed (16 MB)
MAX_FRAME_SIZE = 16 * 1024 * 1024
HEADER_STRUCT = struct.Struct("!I")


def compute_signature(payload_bytes: bytes, secret: str) -> str:
    """Computes HMAC-SHA256 signature for the given bytes."""
    return hmac.new(secret.encode("utf-8"), payload_bytes, hashlib.sha256).hexdigest()


def create_envelope(
    msg_type: str,
    sender_id: str,
    sender_addr: Tuple[str, int],
    payload: Dict[str, Any],
    secret: Optional[str] = None,
    msg_id: Optional[str] = None,
) -> Dict[str, Any]:
    """Builds a standardized message envelope dictionary."""
    envelope = {
        "msg_id": msg_id or uuid.uuid4().hex,
        "type": msg_type,
        "sender_id": sender_id,
        "sender_addr": list(sender_addr),
        "timestamp": time.time(),
        "payload": payload,
        "signature": None,
    }

    if secret:
        # Sign payload + metadata (excluding signature field itself)
        canonical = json.dumps(
            {k: v for k, v in envelope.items() if k != "signature"},
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")
        envelope["signature"] = compute_signature(canonical, secret)

    return envelope


def verify_envelope(envelope: Dict[str, Any], secret: Optional[str] = None) -> bool:
    """Verifies HMAC signature on envelope if a cluster secret is required."""
    if not secret:
        return True

    sig = envelope.get("signature")
    if not sig:
        return False

    canonical = json.dumps(
        {k: v for k, v in envelope.items() if k != "signature"},
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    expected_sig = compute_signature(canonical, secret)
    return hmac.compare_digest(sig, expected_sig)


def encode_frame(envelope: Dict[str, Any]) -> bytes:
    """Encodes a message envelope into a 4-byte length-prefixed bytes payload."""
    payload_bytes = json.dumps(envelope, separators=(",", ":")).encode("utf-8")
    length = len(payload_bytes)
    return HEADER_STRUCT.pack(length) + payload_bytes


async def read_frame(
    reader: asyncio.StreamReader,
    secret: Optional[str] = None,
    max_size: int = MAX_FRAME_SIZE,
) -> Dict[str, Any]:
    """Reads a single framed message from an asyncio StreamReader."""
    try:
        header = await reader.readexactly(HEADER_STRUCT.size)
    except asyncio.IncompleteReadError as e:
        if len(e.partial) == 0:
            raise ConnectionClosedError("Peer closed connection cleanly.")
        raise ProtocolError(f"Incomplete frame header: received {len(e.partial)} bytes.")

    (length,) = HEADER_STRUCT.unpack(header)
    if length > max_size:
        raise FrameTooLargeError(f"Frame size {length} exceeds maximum {max_size} bytes.")

    try:
        payload_bytes = await reader.readexactly(length)
    except asyncio.IncompleteReadError as e:
        raise ProtocolError(f"Incomplete payload: expected {length} bytes, received {len(e.partial)}.")

    try:
        envelope = json.loads(payload_bytes.decode("utf-8"))
    except json.JSONDecodeError as e:
        raise ProtocolError(f"Invalid JSON in frame: {e}")

    if not isinstance(envelope, dict):
        raise ProtocolError("Envelope must be a JSON object.")

    if secret and not verify_envelope(envelope, secret):
        raise AuthenticationError("Invalid message signature; HMAC verification failed.")

    return envelope


async def write_frame(
    writer: asyncio.StreamWriter,
    envelope: Dict[str, Any],
) -> None:
    """Writes a message envelope as a length-prefixed frame to an asyncio StreamWriter."""
    data = encode_frame(envelope)
    writer.write(data)
    await writer.drain()
