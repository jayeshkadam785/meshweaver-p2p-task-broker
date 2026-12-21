"""Distributed Data Pipeline Example with MeshWeaver:
Executes a multi-stage Map-Reduce style workflow distributed across P2P mesh nodes.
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


async def main() -> None:
    print("==================================================================")
    print("   MeshWeaver: Distributed Map-Reduce Pipeline Demo")
    print("==================================================================")

    # 1. Spawn a 3-node cluster
    c_broker = NodeConfig(node_id="coordinator", name="Coordinator", tcp_port=9200, enable_udp_discovery=False, max_workers=1)
    c_worker1 = NodeConfig(node_id="worker-east", name="WorkerEast", tcp_port=9201, seeds=[("127.0.0.1", 9200)], enable_udp_discovery=False, max_workers=3)
    c_worker2 = NodeConfig(node_id="worker-west", name="WorkerWest", tcp_port=9202, seeds=[("127.0.0.1", 9200)], enable_udp_discovery=False, max_workers=3)

    nodes = [MeshNode(c_broker), MeshNode(c_worker1), MeshNode(c_worker2)]
    for n in nodes:
        await n.start()

    await asyncio.sleep(1.0)
    print("[+] 3-node mesh active (Coordinator, WorkerEast, WorkerWest)")

    async with MeshClient("127.0.0.1", 9200) as client:
        # Dataset: 6 chunks of text to analyze and count words
        text_corpus = [
            "MeshWeaver is a decentralized peer-to-peer asynchronous task broker",
            "Zero dependencies means pure Python standard library out of the box",
            "Distributed systems leverage work stealing and lease-based consensus",
            "Gossip protocols provide resilient epidemic membership discovery",
            "High throughput non-blocking asyncio powers low-latency message framing",
            "Resilient self-healing architecture recovers automatically from worker loss",
        ]

        print(f"\n[MAP PHASE] Distributing {len(text_corpus)} text chunks across worker nodes...")
        start_map = time.perf_counter()

        async def _map_chunk(chunk_id: int, text: str):
            words = text.split(" ")
            task = await client.submit(
                name="data.transform",
                args=[words, "uppercase"],
            )
            print(f"  * Chunk {chunk_id} mapped by [{task.assigned_node or 'local'}]: {len(task.result)} tokens")
            return task.result

        map_results = await asyncio.gather(*[
            _map_chunk(idx, text) for idx, text in enumerate(text_corpus)
        ])

        map_time = time.perf_counter() - start_map
        print(f"[MAP PHASE COMPLETE] Completed in {map_time:.3f}s")

        # Reduce Phase: Aggregate word frequencies
        print("\n[REDUCE PHASE] Aggregating word frequency distribution...")
        all_words = []
        for chunk in map_results:
            all_words.extend(chunk)

        frequency: dict[str, int] = {}
        for w in all_words:
            w_clean = w.strip(".,-").upper()
            if w_clean:
                frequency[w_clean] = frequency.get(w_clean, 0) + 1

        top_words = sorted(frequency.items(), key=lambda kv: kv[1], reverse=True)[:8]

        print(f"Total tokens processed: {len(all_words)}")
        print(f"Unique vocabulary:      {len(frequency)}")
        print("\nTop 8 most frequent words across dataset:")
        for word, count in top_words:
            print(f"  - {word:<16} : {count}")

    print("\nStopping mesh cluster...")
    for n in reversed(nodes):
        await n.stop()
    print("[OK] Pipeline completed successfully!")


if __name__ == "__main__":
    asyncio.run(main())
