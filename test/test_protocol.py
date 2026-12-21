"""Unit tests for wire framing, HMAC authentication, and envelope serialization."""

import asyncio
import unittest
from meshweaver.protocol import (
    create_envelope,
    verify_envelope,
    encode_frame,
    read_frame,
    write_frame,
    MsgType,
    AuthenticationError,
    FrameTooLargeError,
    ProtocolError,
    ConnectionClosedError,
)


class TestProtocol(unittest.IsolatedAsyncioTestCase):

    def test_create_and_verify_envelope_no_secret(self):
        env = create_envelope(
            msg_type=MsgType.PING,
            sender_id="node-1",
            sender_addr=("127.0.0.1", 9000),
            payload={"test": 123},
        )
        self.assertEqual(env["type"], MsgType.PING)
        self.assertEqual(env["sender_id"], "node-1")
        self.assertEqual(env["payload"]["test"], 123)
        self.assertIsNone(env["signature"])
        self.assertTrue(verify_envelope(env, secret=None))

    def test_hmac_signature_verification(self):
        secret = "super-secret-mesh-key"
        env = create_envelope(
            msg_type=MsgType.TASK_ANNOUNCE,
            sender_id="node-1",
            sender_addr=("127.0.0.1", 9000),
            payload={"task_id": "abc-123"},
            secret=secret,
        )
        self.assertIsNotNone(env["signature"])
        self.assertTrue(verify_envelope(env, secret=secret))

        # Verification with wrong secret must fail
        self.assertFalse(verify_envelope(env, secret="wrong-secret"))

        # Tampered envelope must fail
        tampered = dict(env)
        tampered["payload"] = {"task_id": "tampered-456"}
        self.assertFalse(verify_envelope(tampered, secret=secret))

    async def test_frame_read_write_roundtrip(self):
        env = create_envelope(
            msg_type=MsgType.HELLO,
            sender_id="node-alice",
            sender_addr=("127.0.0.1", 9001),
            payload={"name": "Alice"},
        )

        encoded = encode_frame(env)
        reader = asyncio.StreamReader()
        reader.feed_data(encoded)
        reader.feed_eof()

        decoded = await read_frame(reader)
        self.assertEqual(decoded["type"], MsgType.HELLO)
        self.assertEqual(decoded["sender_id"], "node-alice")
        self.assertEqual(decoded["payload"]["name"], "Alice")

    async def test_frame_hmac_enforcement_in_reader(self):
        secret = "auth-cluster-key"
        env = create_envelope(
            msg_type=MsgType.HELLO,
            sender_id="node-alice",
            sender_addr=("127.0.0.1", 9001),
            payload={"name": "Alice"},
            secret="different-secret",
        )
        encoded = encode_frame(env)
        reader = asyncio.StreamReader()
        reader.feed_data(encoded)
        reader.feed_eof()

        with self.assertRaises(AuthenticationError):
            await read_frame(reader, secret=secret)

    async def test_oversized_frame_rejected(self):
        # Header specifies size larger than allowed
        import struct
        header = struct.pack("!I", 1000)
        reader = asyncio.StreamReader()
        reader.feed_data(header)
        reader.feed_eof()

        with self.assertRaises(FrameTooLargeError):
            await read_frame(reader, max_size=500)

    async def test_clean_connection_closed(self):
        reader = asyncio.StreamReader()
        reader.feed_eof()

        with self.assertRaises(ConnectionClosedError):
            await read_frame(reader)


if __name__ == "__main__":
    unittest.main()
