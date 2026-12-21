"""Tests for MeshWeaver CLI interface handlers."""

import argparse
import asyncio
import io
import sys
import unittest
from unittest.mock import patch

from meshweaver.config import NodeConfig
from meshweaver.node import MeshNode
from meshweaver.cli import run_submit, run_peers, run_benchmark


class TestCLI(unittest.IsolatedAsyncioTestCase):

    async def asyncSetUp(self):
        self.node = MeshNode(NodeConfig(
            node_id="cli-test-node",
            name="CLINode",
            host="127.0.0.1",
            tcp_port=9450,
            enable_udp_discovery=False,
            max_workers=2,
        ))
        await self.node.start()
        await asyncio.sleep(0.3)

    async def asyncTearDown(self):
        await self.node.stop()

    async def test_cli_submit_and_status(self):
        args = argparse.Namespace(
            host="127.0.0.1",
            port=9450,
            task="math.fibonacci",
            args="[12]",
            kwargs="{}",
            timeout=10.0,
            async_mode=False,
            secret=None,
        )

        stdout_capture = io.StringIO()
        with patch("sys.stdout", stdout_capture):
            await run_submit(args)

        output = stdout_capture.getvalue()
        self.assertIn("Task Execution Result", output)
        self.assertIn("COMPLETED", output)
        self.assertIn("144", output)

    async def test_cli_peers(self):
        args = argparse.Namespace(
            host="127.0.0.1",
            port=9450,
            secret=None,
        )

        stdout_capture = io.StringIO()
        with patch("sys.stdout", stdout_capture):
            await run_peers(args)

        output = stdout_capture.getvalue()
        self.assertIn("MeshWeaver Cluster Directory", output)
        self.assertIn("CLINode (Self)", output)

    async def test_cli_benchmark(self):
        args = argparse.Namespace(
            host="127.0.0.1",
            port=9450,
            count=6,
            concurrency=2,
            secret=None,
        )

        stdout_capture = io.StringIO()
        with patch("sys.stdout", stdout_capture):
            await run_benchmark(args)

        output = stdout_capture.getvalue()
        self.assertIn("Benchmark Results", output)
        self.assertIn("Successful:        6", output)


if __name__ == "__main__":
    unittest.main()
