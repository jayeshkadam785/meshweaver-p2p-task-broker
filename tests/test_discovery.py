"""Unit tests for PeerManager and gossip anti-entropy."""

import asyncio
import time
import unittest
from meshweaver.discovery import PeerManager, PeerState


class TestDiscovery(unittest.IsolatedAsyncioTestCase):

    def setUp(self):
        self.mgr = PeerManager(
            local_id="node-local",
            local_name="LocalNode",
            local_host="127.0.0.1",
            local_port=9000,
            suspect_timeout=0.2,
            dead_timeout=0.5,
        )

    async def test_add_and_update_peer(self):
        peer = await self.mgr.update_or_add_peer(
            node_id="peer-1",
            name="WorkerOne",
            host="127.0.0.1",
            port=9001,
            active_tasks=1,
            max_workers=4,
        )
        self.assertIsNotNone(peer)
        self.assertEqual(peer.node_id, "peer-1")
        self.assertEqual(peer.name, "WorkerOne")
        self.assertEqual(peer.state, PeerState.ALIVE)
        self.assertAlmostEqual(peer.capacity, 0.75)

        # Update peer
        updated = await self.mgr.update_or_add_peer(
            node_id="peer-1",
            name="WorkerOneRenamed",
            host="127.0.0.1",
            port=9001,
            active_tasks=3,
            max_workers=4,
        )
        self.assertEqual(updated.name, "WorkerOneRenamed")
        self.assertEqual(updated.active_tasks, 3)
        self.assertAlmostEqual(updated.capacity, 0.25)

    async def test_digest_export_and_merge(self):
        mgr_a = PeerManager("node-a", "NodeA", "127.0.0.1", 9001)
        mgr_b = PeerManager("node-b", "NodeB", "127.0.0.1", 9002)

        # Add node-c to mgr_a
        await mgr_a.update_or_add_peer("node-c", "NodeC", "127.0.0.1", 9003)

        # Export digest from mgr_a and merge into mgr_b
        digest_a = mgr_a.export_digest()
        await mgr_b.merge_digest(digest_a)

        # mgr_b should now know about node-c
        peer_c = mgr_b.get_peer("node-c")
        self.assertIsNotNone(peer_c)
        self.assertEqual(peer_c.name, "NodeC")

    async def test_health_evaluation_suspect_and_dead(self):
        peer = await self.mgr.update_or_add_peer(
            node_id="peer-ghost",
            name="GhostNode",
            host="127.0.0.1",
            port=9999,
        )
        # Artificially age peer's last seen
        peer.last_seen = time.time() - 0.3
        await self.mgr.evaluate_health()
        self.assertEqual(peer.state, PeerState.SUSPECT)

        peer.last_seen = time.time() - 0.6
        await self.mgr.evaluate_health()
        self.assertEqual(peer.state, PeerState.DEAD)


if __name__ == "__main__":
    unittest.main()
