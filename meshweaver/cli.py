"""Command-line interface (CLI) for MeshWeaver nodes, clients, and benchmarks."""

from __future__ import annotations
import argparse
import asyncio
import json
import logging
import signal
import sys
import time
from typing import Any, List, Optional

from .config import NodeConfig
from .node import MeshNode
from .client import MeshClient
from .task import TaskStatus


def setup_logging(verbose: bool = False) -> None:
    level = logging.DEBUG if verbose else logging.INFO
    fmt = "%(asctime)s [%(levelname)s] %(name)s: %(message)s"
    logging.basicConfig(level=level, format=fmt, datefmt="%H:%M:%S")


def parse_seeds(seed_str: Optional[str]) -> List[tuple[str, int]]:
    if not seed_str:
        return []
    res = []
    for item in seed_str.split(","):
        item = item.strip()
        if not item:
            continue
        parts = item.split(":")
        res.append((parts[0], int(parts[1])))
    return res


async def run_start(args: argparse.Namespace) -> None:
    seeds = parse_seeds(args.seeds)
    tags = [t.strip() for t in args.tags.split(",")] if args.tags else []

    config = NodeConfig(
        name=args.name,
        host=args.host,
        tcp_port=args.port,
        seeds=seeds,
        enable_udp_discovery=not args.no_udp,
        udp_port=args.udp_port,
        max_workers=args.workers,
        dashboard_enabled=args.dashboard or (args.dashboard_port is not None),
        dashboard_host=args.dashboard_host or args.host,
        dashboard_port=args.dashboard_port or 8080,
        cluster_secret=args.secret,
        tags=tags,
    )

    node = MeshNode(config)
    await node.start()

    stop_event = asyncio.Event()

    def _sig_handler(*_: Any) -> None:
        stop_event.set()

    if sys.platform != "win32":
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.add_signal_handler(sig, _sig_handler)

    print(f"\n=======================================================")
    print(f"  MeshWeaver Node Running: {config.name}")
    print(f"  TCP Address:             {config.host}:{config.tcp_port}")
    if config.enable_udp_discovery:
        print(f"  UDP LAN Beacon:          Port {config.udp_port}")
    if config.dashboard_enabled:
        print(f"  Web Dashboard:           http://{config.dashboard_host}:{config.dashboard_port}")
    print(f"  Max Local Workers:       {config.max_workers}")
    print(f"=======================================================\n")

    try:
        if sys.platform == "win32":
            # On Windows, sleep loop allows KeyboardInterrupt to be received
            while not stop_event.is_set():
                await asyncio.sleep(0.5)
        else:
            await stop_event.wait()
    except (KeyboardInterrupt, asyncio.CancelledError):
        pass
    finally:
        print("\nShutting down node gracefully...")
        await node.stop()


async def run_submit(args: argparse.Namespace) -> None:
    task_args = json.loads(args.args) if args.args else []
    task_kwargs = json.loads(args.kwargs) if args.kwargs else {}

    client = MeshClient(host=args.host, port=args.port, cluster_secret=args.secret)

    if args.async_mode:
        task_id = await client.submit_async(
            name=args.task,
            args=task_args,
            kwargs=task_kwargs,
            timeout=args.timeout,
        )
        print(f"Task submitted asynchronously with ID: {task_id}")
    else:
        print(f"Submitting task '{args.task}' to {args.host}:{args.port}...")
        start_t = time.perf_counter()
        task = await client.submit(
            name=args.task,
            args=task_args,
            kwargs=task_kwargs,
            timeout=args.timeout,
        )
        elapsed = time.perf_counter() - start_t
        print(f"\n--- Task Execution Result ---")
        print(f"Task ID:    {task.task_id}")
        print(f"Status:     {task.status}")
        print(f"Executed on:{task.assigned_node or 'local'}")
        print(f"Duration:   {elapsed:.3f}s")
        if task.status == TaskStatus.COMPLETED:
            print(f"Result:     {json.dumps(task.result, indent=2)}")
        else:
            print(f"Error:      {task.error}")


async def run_status(args: argparse.Namespace) -> None:
    client = MeshClient(host=args.host, port=args.port, cluster_secret=args.secret)
    task = await client.get_task(args.task_id)
    if not task:
        print(f"Task '{args.task_id}' not found.")
        return

    print(f"\n--- Task Status: {task.task_id} ---")
    print(f"Name:        {task.name}")
    print(f"Status:      {task.status}")
    print(f"Origin Node: {task.origin_node}")
    print(f"Worker Node: {task.assigned_node or 'None'}")
    print(f"Retries:     {task.retries}/{task.max_retries}")
    if task.duration:
        print(f"Duration:    {task.duration:.3f}s")
    if task.result is not None:
        print(f"Result:      {json.dumps(task.result, indent=2)}")
    if task.error:
        print(f"Error:       {task.error}")


async def run_peers(args: argparse.Namespace) -> None:
    client = MeshClient(host=args.host, port=args.port, cluster_secret=args.secret)
    status = await client.get_cluster_status()
    local = status.get("local", {})
    peers = status.get("peers", [])

    print(f"\n=== MeshWeaver Cluster Directory ===")
    print(f"Connected to Local Node: {local.get('name')} ({local.get('node_id')}) at {local.get('host')}:{local.get('port')}\n")
    print(f"{'NAME':<20} {'NODE ID':<12} {'ADDRESS':<22} {'STATE':<10} {'TASKS':<8} {'LATENCY'}")
    local_addr = f"{local.get('host', '127.0.0.1')}:{local.get('port', 9000)}"
    local_name = f"{(local.get('name') or 'local')} (Self)"
    local_id = (local.get("node_id") or "")[:10]
    print(f"{local_name:<20} {local_id:<12} {local_addr:<22} {'ALIVE':<10} {'-':<8} {'0 ms'}")

    for p in peers:
        name = p.get("name", "")[:18]
        nid = p.get("node_id", "")[:10]
        addr = f"{p.get('host')}:{p.get('port')}"
        state = p.get("state", "UNKNOWN")
        tasks = f"{p.get('active_tasks', 0)}/{p.get('max_workers', 4)}"
        lat = f"{p.get('latency_ms', 0):.1f} ms"
        print(f"{name:<20} {nid:<12} {addr:<22} {state:<10} {tasks:<8} {lat}")
    print("-" * 80)


async def run_tasks(args: argparse.Namespace) -> None:
    client = MeshClient(host=args.host, port=args.port, cluster_secret=args.secret)
    status = await client.get_cluster_status()
    tasks = status.get("tasks", [])

    print(f"\n=== Recent Tasks in Mesh ({len(tasks)} recorded) ===")
    print(f"{'TASK ID':<10} {'NAME':<18} {'STATUS':<12} {'ORIGIN':<10} {'WORKER':<10} {'DURATION'}")
    print("-" * 75)
    for t in tasks:
        tid = t.get("task_id", "")[:8]
        name = t.get("name", "")[:16]
        stat = t.get("status", "")
        orig = (t.get("origin_node") or "-")[:8]
        work = (t.get("assigned_node") or "-")[:8]
        dur = "-"
        if t.get("started_at"):
            end = t.get("finished_at") or time.time()
            dur = f"{end - t['started_at']:.2f}s"
        print(f"{tid:<10} {name:<18} {stat:<12} {orig:<10} {work:<10} {dur}")
    print("-" * 75)


async def run_benchmark(args: argparse.Namespace) -> None:
    client = MeshClient(host=args.host, port=args.port, cluster_secret=args.secret)
    count = args.count
    concurrency = args.concurrency

    print(f"\nStarting benchmark: dispatching {count} tasks with concurrency {concurrency}...")
    start_time = time.perf_counter()

    sem = asyncio.Semaphore(concurrency)
    latencies: List[float] = []
    successes = 0
    failures = 0

    async def _worker(idx: int) -> None:
        nonlocal successes, failures
        async with sem:
            t0 = time.perf_counter()
            try:
                task = await client.submit(
                    name="math.fibonacci",
                    args=[25],
                    timeout=10.0,
                )
                dt = time.perf_counter() - t0
                if task.status == TaskStatus.COMPLETED:
                    successes += 1
                    latencies.append(dt)
                else:
                    failures += 1
            except Exception:
                failures += 1

    tasks = [_worker(i) for i in range(count)]
    await asyncio.gather(*tasks)

    total_time = time.perf_counter() - start_time
    throughput = count / total_time if total_time > 0 else 0

    latencies.sort()
    p50 = latencies[len(latencies) // 2] * 1000 if latencies else 0
    p95 = latencies[int(len(latencies) * 0.95)] * 1000 if latencies else 0

    print(f"\n================ Benchmark Results ================")
    print(f"Total Tasks:       {count}")
    print(f"Successful:        {successes}")
    print(f"Failed:            {failures}")
    print(f"Total Time:        {total_time:.2f}s")
    print(f"Throughput:        {throughput:.1f} tasks/sec")
    print(f"Median Latency:    {p50:.1f} ms")
    print(f"95th Pct Latency:  {p95:.1f} ms")
    print(f"===================================================\n")


def main() -> None:
    parser = argparse.ArgumentParser(
        prog="meshweaver",
        description="MeshWeaver: Zero-Dependency P2P Async Task Broker",
    )
    parser.add_argument("-v", "--verbose", action="store_true", help="Enable verbose debug logging")

    subparsers = parser.add_subparsers(dest="command", required=True)

    # Subcommand: start
    p_start = subparsers.add_parser("start", help="Start a MeshWeaver node")
    p_start.add_argument("--name", type=str, help="Human-readable node name")
    p_start.add_argument("--host", type=str, default="127.0.0.1", help="Host IP to bind (default: 127.0.0.1)")
    p_start.add_argument("--port", type=int, default=9000, help="TCP port (default: 9000)")
    p_start.add_argument("--seeds", type=str, help="Comma-separated bootstrap seed peers (e.g. 127.0.0.1:9000)")
    p_start.add_argument("--no-udp", action="store_true", help="Disable UDP LAN auto-discovery beacon")
    p_start.add_argument("--udp-port", type=int, default=9099, help="UDP discovery port (default: 9099)")
    p_start.add_argument("--workers", type=int, default=4, help="Max local concurrent worker slots (default: 4)")
    p_start.add_argument("--dashboard", action="store_true", help="Enable web dashboard")
    p_start.add_argument("--dashboard-host", type=str, default="127.0.0.1", help="Dashboard host (default: 127.0.0.1)")
    p_start.add_argument("--dashboard-port", type=int, default=8080, help="Dashboard port (default: 8080)")
    p_start.add_argument("--secret", type=str, help="Cluster secret for HMAC authentication")
    p_start.add_argument("--tags", type=str, help="Comma-separated node tags")

    # Subcommand: submit
    p_sub = subparsers.add_parser("submit", help="Submit a task into the mesh")
    p_sub.add_argument("--host", type=str, default="127.0.0.1", help="Target node host (default: 127.0.0.1)")
    p_sub.add_argument("--port", type=int, default=9000, help="Target node port (default: 9000)")
    p_sub.add_argument("--task", type=str, required=True, help="Task name (e.g. echo, math.fibonacci)")
    p_sub.add_argument("--args", type=str, default="[]", help="JSON array of positional arguments")
    p_sub.add_argument("--kwargs", type=str, default="{}", help="JSON object of keyword arguments")
    p_sub.add_argument("--timeout", type=float, default=60.0, help="Task timeout in seconds")
    p_sub.add_argument("--async", dest="async_mode", action="store_true", help="Do not wait for completion; return task ID")
    p_sub.add_argument("--secret", type=str, help="Cluster secret for HMAC authentication")

    # Subcommand: status
    p_stat = subparsers.add_parser("status", help="Get status of a submitted task")
    p_stat.add_argument("task_id", type=str, help="Task ID")
    p_stat.add_argument("--host", type=str, default="127.0.0.1", help="Target node host")
    p_stat.add_argument("--port", type=int, default=9000, help="Target node port")
    p_stat.add_argument("--secret", type=str, help="Cluster secret")

    # Subcommand: peers
    p_peers = subparsers.add_parser("peers", help="List cluster peer nodes and membership table")
    p_peers.add_argument("--host", type=str, default="127.0.0.1", help="Target node host")
    p_peers.add_argument("--port", type=int, default=9000, help="Target node port")
    p_peers.add_argument("--secret", type=str, help="Cluster secret")

    # Subcommand: tasks
    p_tasks = subparsers.add_parser("tasks", help="List recent tasks executed in cluster")
    p_tasks.add_argument("--host", type=str, default="127.0.0.1", help="Target node host")
    p_tasks.add_argument("--port", type=int, default=9000, help="Target node port")
    p_tasks.add_argument("--secret", type=str, help="Cluster secret")

    # Subcommand: benchmark
    p_bench = subparsers.add_parser("benchmark", help="Run cluster throughput benchmark")
    p_bench.add_argument("--host", type=str, default="127.0.0.1", help="Target node host")
    p_bench.add_argument("--port", type=int, default=9000, help="Target node port")
    p_bench.add_argument("--count", type=int, default=30, help="Number of tasks to submit")
    p_bench.add_argument("--concurrency", type=int, default=5, help="Concurrent client requests")
    p_bench.add_argument("--secret", type=str, help="Cluster secret")

    args = parser.parse_args()
    setup_logging(args.verbose)

    cmd_map = {
        "start": run_start,
        "submit": run_submit,
        "status": run_status,
        "peers": run_peers,
        "tasks": run_tasks,
        "benchmark": run_benchmark,
    }

    handler = cmd_map.get(args.command)
    if handler:
        try:
            asyncio.run(handler(args))
        except KeyboardInterrupt:
            pass


if __name__ == "__main__":
    main()
