"""Failover and Self-Healing Demonstration with MeshWeaver:
Demonstrates automatic lease expiration detection and task recovery when an assigned worker crashes midway.
"""

import asyncio
import sys
import time
from pathlib import Path

# Ensure project root is importable
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from meshweaver.config import NodeConfig
from meshweaver.node import MeshNode
from meshweaver.client import MeshClient
from meshweaver.task import TaskStatus


async def main() -> None:
    print("==================================================================")
    print("   MeshWeaver: Worker Failure & Task Recovery Demo")
    print("==================================================================")

    # 1. Start Node A (Coordinator with 0 workers initially so it MUST delegate)
    cfg_a = NodeConfig(
        node_id="coordinator",
        name="Coordinator",
        tcp_port=9300,
        enable_udp_discovery=False,
        max_workers=0,  # Initially has 0 workers so it gives work to worker-1
        lease_ttl=2.0,   # Short lease TTL for fast failover demo
        task_claim_timeout=0.5,
    )
    node_a = MeshNode(cfg_a)
    await node_a.start()
    print("[+] Coordinator started on port 9300 (0 worker slots)")

    # 2. Start Worker Node 1
    cfg_b = NodeConfig(
        node_id="worker-doomed",
        name="WorkerDoomed",
        tcp_port=9301,
        seeds=[("127.0.0.1", 9300)],
        enable_udp_discovery=False,
        max_workers=2,
        lease_renewal_interval=0.5,
    )
    node_b = MeshNode(cfg_b)
    await node_b.start()
    print("[+] WorkerDoomed started on port 9301 (2 worker slots)")

    await asyncio.sleep(0.8)

    # 3. Submit a 2-second sleep task asynchronously to Coordinator
    print("\n[STEP 1] Submitting a 2-second task to Coordinator...")
    async with MeshClient("127.0.0.1", 9300) as client:
        task_id = await client.submit_async(
            name="sleep",
            args=[2.0, "Worker recovered successfully"],
            timeout=10.0,
        )
        print(f"Task dispatched with ID: {task_id}")

        # Wait for WorkerDoomed to claim and start the task
        await asyncio.sleep(1.0)
        task_state = await client.get_task(task_id)
        print(f"Task state: Status={task_state.status}, Assigned={task_state.assigned_node}")

        # 4. Crash WorkerDoomed abruptly!
        print("\n[STEP 2] Simulating SUDDEN CRASH of WorkerDoomed...")
        await node_b.stop()
        print("[!] WorkerDoomed terminated abruptly while holding task lease!")

        # 5. Enable workers on Coordinator so it can recover the task locally
        print("\n[STEP 3] Opening local worker capacity on Coordinator for recovery...")
        node_a.worker_pool.max_workers = 2

        # 6. Monitor task until failover watchdog reclaims and completes it
        print("Waiting for lease watchdog to detect missed heartbeats...")
        t_start = time.perf_counter()
        while True:
            await asyncio.sleep(0.5)
            t = await client.get_task(task_id)
            elapsed = time.perf_counter() - t_start
            print(f"  [{elapsed:4.1f}s] Task Status: {t.status:<10} | Assigned: {t.assigned_node or 'None'} | Retries: {t.retries}")
            if t.status in (TaskStatus.COMPLETED, TaskStatus.FAILED):
                print(f"\n[FINAL OUTCOME] Task {t.task_id[:8]} finished with status: {t.status}")
                print(f"Final Result: {t.result}")
                print(f"Executed by:  {t.assigned_node}")
                break
            if elapsed > 10.0:
                print("[!] Timeout waiting for task failover recovery.")
                break

    await node_a.stop()
    print("\n[OK] Failover demo complete!")


if __name__ == "__main__":
    asyncio.run(main())
