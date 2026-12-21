"""End-to-End Integration tests for multi-node clustering, distributed scheduling, and failover."""

import asyncio
import unittest
from meshweaver.config import NodeConfig
from meshweaver.node import MeshNode
from meshweaver.client import MeshClient
from meshweaver.task import TaskStatus


class TestP2PMeshCluster(unittest.IsolatedAsyncioTestCase):

    async def asyncSetUp(self):
        # Configure Node A (Seed Node)
        self.config_a = NodeConfig(
            node_id="node-a",
            name="NodeA",
            host="127.0.0.1",
            tcp_port=9810,
            enable_udp_discovery=False,
            max_workers=2,
            gossip_interval=0.5,
            lease_ttl=2.0,
            lease_renewal_interval=0.5,
            task_claim_timeout=0.5,
        )
        self.node_a = MeshNode(self.config_a)

        # Configure Node B (Worker Peer)
        self.config_b = NodeConfig(
            node_id="node-b",
            name="NodeB",
            host="127.0.0.1",
            tcp_port=9811,
            seeds=[("127.0.0.1", 9810)],
            enable_udp_discovery=False,
            max_workers=2,
            gossip_interval=0.5,
            lease_ttl=2.0,
            lease_renewal_interval=0.5,
            task_claim_timeout=0.5,
        )
        self.node_b = MeshNode(self.config_b)

        await self.node_a.start()
        await self.node_b.start()

        # Wait briefly for HELLO / Gossip handshake
        await asyncio.sleep(0.8)

    async def asyncTearDown(self):
        await self.node_b.stop()
        await self.node_a.stop()

    async def test_cluster_peer_discovery(self):
        # Verify Node A sees Node B and Node B sees Node A
        peer_b = self.node_a.peer_manager.get_peer("node-b")
        peer_a = self.node_b.peer_manager.get_peer("node-a")

        self.assertIsNotNone(peer_b)
        self.assertIsNotNone(peer_a)
        self.assertEqual(peer_b.name, "NodeB")
        self.assertEqual(peer_a.name, "NodeA")

    async def test_client_submit_and_execute_task(self):
        # Connect client to Node A and submit fibonacci
        async with MeshClient("127.0.0.1", 9810) as client:
            task = await client.submit(
                name="math.fibonacci",
                args=[15],
                timeout=5.0,
            )
            self.assertEqual(task.status, TaskStatus.COMPLETED)
            self.assertEqual(task.result, 610)

    async def test_distributed_task_distribution_across_nodes(self):
        # Start Node C with 0 workers (broker-only node)
        config_c = NodeConfig(
            node_id="node-c",
            name="NodeC-BrokerOnly",
            host="127.0.0.1",
            tcp_port=9812,
            seeds=[("127.0.0.1", 9810)],
            enable_udp_discovery=False,
            max_workers=0,  # Cannot execute anything locally!
            task_claim_timeout=0.5,
        )
        node_c = MeshNode(config_c)
        await node_c.start()
        await asyncio.sleep(0.5)

        try:
            # Submit to Broker Node C; Node C must announce and delegate to Node A or Node B
            async with MeshClient("127.0.0.1", 9812) as client:
                task = await client.submit(
                    name="data.transform",
                    args=[["hello", "mesh", "weaver"], "uppercase"],
                    timeout=5.0,
                )
                self.assertEqual(task.status, TaskStatus.COMPLETED)
                self.assertEqual(task.result, ["HELLO", "MESH", "WEAVER"])
                # Task must have been executed on either Node A or Node B, NOT Node C
                self.assertIn(task.assigned_node, ("node-a", "node-b"))
        finally:
            await node_c.stop()

    async def test_client_get_cluster_status(self):
        async with MeshClient("127.0.0.1", 9810) as client:
            status = await client.get_cluster_status()
            self.assertEqual(status["local"]["node_id"], "node-a")
            self.assertGreaterEqual(len(status["peers"]), 1)
            self.assertIn("capacity_ratio", status["stats"])


if __name__ == "__main__":
    unittest.main()
