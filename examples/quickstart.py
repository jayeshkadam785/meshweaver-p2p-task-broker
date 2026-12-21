"""Quickstart demonstration of MeshWeaver:
Spins up a 3-node in-process P2P mesh cluster, dispatches concurrent tasks, and displays results.
"""

import asyncio
import sys
from pathlib import Path

# Ensure project root is importable when running script directly
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from meshweaver.config import NodeConfig
from meshweaver.node import MeshNode
from meshweaver.client import MeshClient


async def main() -> None:
    print("==================================================================")
    print("   MeshWeaver: Zero-Dependency P2P Async Task Broker Demo")
    print("==================================================================")

    # 1. Start Seed Node (Node 1)
    cfg1 = NodeConfig(
        node_id="node-alpha",
        name="Node-Alpha",
        host="127.0.0.1",
        tcp_port=9100,
        enable_udp_discovery=False,
        max_workers=2,
    )
    node1 = MeshNode(cfg1)
    await node1.start()
    print("[+] Started Node-Alpha (Seed) on port 9100")

    # 2. Start Worker Node (Node 2)
    cfg2 = NodeConfig(
        node_id="node-beta",
        name="Node-Beta",
        host="127.0.0.1",
        tcp_port=9101,
        seeds=[("127.0.0.1", 9100)],
        enable_udp_discovery=False,
        max_workers=2,
    )
    node2 = MeshNode(cfg2)
    await node2.start()
    print("[+] Started Node-Beta on port 9101 (bootstrapped with Node-Alpha)")

    # 3. Start Worker Node (Node 3)
    cfg3 = NodeConfig(
        node_id="node-gamma",
        name="Node-Gamma",
        host="127.0.0.1",
        tcp_port=9102,
        seeds=[("127.0.0.1", 9100)],
        enable_udp_discovery=False,
        max_workers=2,
    )
    node3 = MeshNode(cfg3)
    await node3.start()
    print("[+] Started Node-Gamma on port 9102 (bootstrapped with Node-Alpha)")

    # Allow a moment for initial gossip convergence
    await asyncio.sleep(1.0)

    # 4. Connect with MeshClient and inspect cluster directory
    print("\n--- Inspecting Mesh Topology ---")
    async with MeshClient("127.0.0.1", 9100) as client:
        status = await client.get_cluster_status()
        peers = status.get("peers", [])
        print(f"Node-Alpha peers count: {len(peers)}")
        for p in peers:
            print(f"  * Peer: {p['name']} ({p['node_id']}) at {p['host']}:{p['port']} [{p['state']}]")

        # 5. Dispatch heterogeneous tasks concurrently across the mesh
        print("\n--- Dispatching Concurrent Tasks across the Mesh ---")
        task_definitions = [
            ("math.fibonacci", [30], {}, "Compute Fibonacci(30)"),
            ("math.primes", [100], {}, "Calculate prime numbers <= 100"),
            ("data.transform", [["async", "mesh", "p2p", "fabric"], "uppercase"], {}, "Transform strings to UPPER"),
            ("echo", ["Hello from P2P MeshWeaver!"], {}, "Echo message"),
            ("system.info", [], {}, "Fetch execution system telemetry"),
            ("sleep", [0.5, "I/O simulation done"], {}, "Asynchronous wait"),
        ]

        async def _dispatch_task(name, args, kwargs, desc):
            print(f"-> Submitting task: {name} ({desc})")
            t = await client.submit(name, args, kwargs)
            print(f"<- [DONE] Task: {t.name:<16} | Status: {t.status:<9} | Executed on: {t.assigned_node or 'local'}")
            return t

        results = await asyncio.gather(*[
            _dispatch_task(name, args, kwargs, desc)
            for name, args, kwargs, desc in task_definitions
        ])

        print("\n--- Task Execution Summary ---")
        for t in results:
            res_preview = str(t.result)
            if len(res_preview) > 60:
                res_preview = res_preview[:57] + "..."
            print(f"  * Task ID {t.task_id[:8]} ({t.name}): Result = {res_preview}")

    # Clean shutdown
    print("\nStopping cluster nodes...")
    await node3.stop()
    await node2.stop()
    await node1.stop()
    print("[OK] All nodes stopped cleanly. Demo complete!")


if __name__ == "__main__":
    asyncio.run(main())
