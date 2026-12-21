"""Embedded zero-dependency HTTP & SSE Real-time Visual Dashboard for MeshWeaver."""

from __future__ import annotations
import asyncio
import json
import logging
import time
from typing import Any, Callable, Coroutine, Dict, List, Optional, Tuple

logger = logging.getLogger("meshweaver.dashboard")

DASHBOARD_HTML = """<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8">
  <meta name="viewport" content="width=device-width, initial-scale=1.0">
  <title>MeshWeaver - P2P Mesh Dashboard</title>
  <style>
    :root {
      --bg: #0b0f19;
      --card-bg: rgba(22, 27, 46, 0.7);
      --card-border: rgba(255, 255, 255, 0.08);
      --text: #f0f3fa;
      --text-muted: #8b9bb4;
      --primary: #3b82f6;
      --primary-glow: rgba(59, 130, 246, 0.3);
      --accent: #10b981;
      --warning: #f59e0b;
      --danger: #ef4444;
      --purple: #8b5cf6;
    }
    * { box-sizing: border-box; margin: 0; padding: 0; }
    body {
      font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, Helvetica, Arial, sans-serif;
      background: radial-gradient(circle at 50% 0%, #151e36 0%, var(--bg) 70%);
      color: var(--text);
      min-height: 100vh;
      padding: 24px;
    }
    header {
      display: flex;
      justify-content: space-between;
      align-items: center;
      padding-bottom: 24px;
      border-bottom: 1px solid var(--card-border);
      margin-bottom: 24px;
    }
    .brand {
      display: flex;
      align-items: center;
      gap: 12px;
    }
    .logo-badge {
      width: 40px;
      height: 40px;
      border-radius: 10px;
      background: linear-gradient(135deg, #3b82f6, #8b5cf6);
      display: flex;
      align-items: center;
      justify-content: center;
      font-weight: 800;
      font-size: 20px;
      box-shadow: 0 0 20px var(--primary-glow);
    }
    h1 { font-size: 22px; font-weight: 700; letter-spacing: -0.5px; }
    .subtitle { font-size: 13px; color: var(--text-muted); }
    .node-pill {
      background: rgba(255, 255, 255, 0.05);
      border: 1px solid var(--card-border);
      padding: 6px 14px;
      border-radius: 20px;
      font-size: 13px;
      display: flex;
      align-items: center;
      gap: 8px;
    }
    .pulse-dot {
      width: 8px;
      height: 8px;
      border-radius: 50%;
      background: var(--accent);
      box-shadow: 0 0 10px var(--accent);
      animation: pulse 2s infinite;
    }
    @keyframes pulse {
      0% { transform: scale(0.95); opacity: 0.8; }
      50% { transform: scale(1.3); opacity: 1; }
      100% { transform: scale(0.95); opacity: 0.8; }
    }
    .grid {
      display: grid;
      grid-template-columns: repeat(auto-fit, minmax(220px, 1fr));
      gap: 16px;
      margin-bottom: 24px;
    }
    .stat-card {
      background: var(--card-bg);
      backdrop-filter: blur(12px);
      border: 1px solid var(--card-border);
      border-radius: 12px;
      padding: 18px;
      position: relative;
      overflow: hidden;
    }
    .stat-label { font-size: 12px; color: var(--text-muted); text-transform: uppercase; font-weight: 600; }
    .stat-val { font-size: 28px; font-weight: 700; margin-top: 6px; }
    
    .layout-2col {
      display: grid;
      grid-template-columns: 1fr 1fr;
      gap: 24px;
      margin-bottom: 24px;
    }
    @media (max-width: 900px) { .layout-2col { grid-template-columns: 1fr; } }

    .panel {
      background: var(--card-bg);
      backdrop-filter: blur(12px);
      border: 1px solid var(--card-border);
      border-radius: 14px;
      padding: 20px;
      display: flex;
      flex-direction: column;
    }
    .panel-head {
      display: flex;
      justify-content: space-between;
      align-items: center;
      margin-bottom: 16px;
    }
    .panel-title { font-size: 16px; font-weight: 600; }

    #topo-svg {
      width: 100%;
      height: 320px;
      background: rgba(0, 0, 0, 0.2);
      border-radius: 10px;
    }
    
    .table-container {
      overflow-x: auto;
      max-height: 340px;
    }
    table {
      width: 100%;
      border-collapse: collapse;
      font-size: 13px;
    }
    th, td {
      padding: 10px 12px;
      text-align: left;
      border-bottom: 1px solid rgba(255, 255, 255, 0.05);
    }
    th {
      color: var(--text-muted);
      font-weight: 600;
      position: sticky;
      top: 0;
      background: #141a2e;
    }
    .badge {
      display: inline-block;
      padding: 3px 8px;
      border-radius: 12px;
      font-size: 11px;
      font-weight: 600;
    }
    .badge-COMPLETED { background: rgba(16, 185, 129, 0.2); color: #34d399; }
    .badge-RUNNING { background: rgba(59, 130, 246, 0.2); color: #60a5fa; }
    .badge-PENDING { background: rgba(245, 158, 11, 0.2); color: #fbbf24; }
    .badge-OFFERED { background: rgba(139, 92, 246, 0.2); color: #c084fc; }
    .badge-FAILED { background: rgba(239, 68, 68, 0.2); color: #f87171; }
    .badge-ALIVE { background: rgba(16, 185, 129, 0.2); color: #34d399; }
    .badge-SUSPECT { background: rgba(245, 158, 11, 0.2); color: #fbbf24; }
    .badge-DEAD { background: rgba(239, 68, 68, 0.2); color: #f87171; }

    .form-group {
      margin-bottom: 12px;
    }
    label {
      display: block;
      font-size: 12px;
      color: var(--text-muted);
      margin-bottom: 4px;
    }
    input, select, textarea {
      width: 100%;
      padding: 8px 12px;
      border-radius: 8px;
      border: 1px solid var(--card-border);
      background: rgba(0, 0, 0, 0.3);
      color: var(--text);
      font-family: inherit;
      font-size: 13px;
    }
    input:focus, select:focus, textarea:focus {
      outline: none;
      border-color: var(--primary);
    }
    .btn {
      background: var(--primary);
      color: white;
      border: none;
      padding: 10px 16px;
      border-radius: 8px;
      font-weight: 600;
      font-size: 13px;
      cursor: pointer;
      transition: background 0.2s;
    }
    .btn:hover { background: #2563eb; }
    .mono { font-family: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace; }
  </style>
</head>
<body>
  <header>
    <div class="brand">
      <div class="logo-badge">W</div>
      <div>
        <h1>MeshWeaver Fabric</h1>
        <div class="subtitle">Zero-Dependency P2P Async Task Broker</div>
      </div>
    </div>
    <div class="node-pill">
      <span class="pulse-dot"></span>
      <span id="local-node-name">Connecting...</span>
      <span class="mono" id="local-node-addr" style="color: var(--text-muted);"></span>
    </div>
  </header>

  <div class="grid">
    <div class="stat-card">
      <div class="stat-label">Active Mesh Nodes</div>
      <div class="stat-val" id="stat-nodes">0</div>
    </div>
    <div class="stat-card">
      <div class="stat-label">Running Tasks</div>
      <div class="stat-val" id="stat-running" style="color: #60a5fa;">0</div>
    </div>
    <div class="stat-card">
      <div class="stat-label">Completed Tasks</div>
      <div class="stat-val" id="stat-completed" style="color: #34d399;">0</div>
    </div>
    <div class="stat-card">
      <div class="stat-label">Worker Capacity</div>
      <div class="stat-val" id="stat-capacity">0%</div>
    </div>
  </div>

  <div class="layout-2col">
    <!-- Topology Graph -->
    <div class="panel">
      <div class="panel-head">
        <span class="panel-title">Mesh Topology Graph</span>
        <span class="subtitle">Real-time Gossip Peer Map</span>
      </div>
      <svg id="topo-svg" viewBox="-200 -160 400 320"></svg>
    </div>

    <!-- Submit Task -->
    <div class="panel">
      <div class="panel-head">
        <span class="panel-title">Dispatch New Task</span>
        <span class="subtitle">Submit into the P2P Mesh</span>
      </div>
      <form id="task-form">
        <div class="form-group">
          <label>Task Handler</label>
          <select id="task-name">
            <option value="echo">echo (Returns input)</option>
            <option value="math.fibonacci">math.fibonacci (Iterative Fibonacci)</option>
            <option value="math.primes">math.primes (Sieve of Eratosthenes)</option>
            <option value="data.transform">data.transform (List Transformer)</option>
            <option value="sleep">sleep (Async I/O wait simulation)</option>
            <option value="benchmark.work">benchmark.work (CPU Stress Loop)</option>
            <option value="system.info">system.info (Node Telemetry)</option>
          </select>
        </div>
        <div class="form-group">
          <label>Positional Arguments (JSON Array)</label>
          <input type="text" id="task-args" value='[35]' class="mono">
        </div>
        <div class="form-group">
          <label>Keyword Arguments (JSON Object)</label>
          <input type="text" id="task-kwargs" value='{}' class="mono">
        </div>
        <button type="submit" class="btn" style="width: 100%;">Dispatch Task</button>
      </form>
      <div id="submit-feedback" style="margin-top: 10px; font-size: 12px;"></div>
    </div>
  </div>

  <!-- Task Stream Table -->
  <div class="panel" style="margin-bottom: 24px;">
    <div class="panel-head">
      <span class="panel-title">Task Ledger</span>
      <span class="subtitle">Distributed execution log</span>
    </div>
    <div class="table-container">
      <table>
        <thead>
          <tr>
            <th>Task ID</th>
            <th>Task</th>
            <th>Status</th>
            <th>Origin</th>
            <th>Worker</th>
            <th>Duration</th>
            <th>Result / Error</th>
          </tr>
        </thead>
        <tbody id="task-table-body">
          <tr><td colspan="7" style="text-align: center; color: var(--text-muted);">No tasks recorded yet</td></tr>
        </tbody>
      </table>
    </div>
  </div>

  <!-- Connected Peers Table -->
  <div class="panel">
    <div class="panel-head">
      <span class="panel-title">Peer Membership Table</span>
      <span class="subtitle">Gossip Protocol Directory</span>
    </div>
    <div class="table-container">
      <table>
        <thead>
          <tr>
            <th>Node Name</th>
            <th>Node ID</th>
            <th>Address</th>
            <th>State</th>
            <th>Active Tasks</th>
            <th>Latency</th>
            <th>Last Seen</th>
          </tr>
        </thead>
        <tbody id="peer-table-body"></tbody>
      </table>
    </div>
  </div>

  <script>
    let clusterState = { local: {}, peers: [], tasks: [], stats: {} };

    // Update form defaults on select change
    document.getElementById('task-name').addEventListener('change', (e) => {
      const argsInput = document.getElementById('task-args');
      if (e.target.value === 'math.fibonacci') argsInput.value = '[35]';
      else if (e.target.value === 'math.primes') argsInput.value = '[1000]';
      else if (e.target.value === 'echo') argsInput.value = '["Hello MeshWeaver!"]';
      else if (e.target.value === 'sleep') argsInput.value = '[2.0, "woke up"]';
      else if (e.target.value === 'benchmark.work') argsInput.value = '[200000]';
      else if (e.target.value === 'data.transform') argsInput.value = '[["apple", "banana", "cherry"], "uppercase"]';
      else argsInput.value = '[]';
    });

    document.getElementById('task-form').addEventListener('submit', async (e) => {
      e.preventDefault();
      const fb = document.getElementById('submit-feedback');
      try {
        const name = document.getElementById('task-name').value;
        const args = JSON.parse(document.getElementById('task-args').value || '[]');
        const kwargs = JSON.parse(document.getElementById('task-kwargs').value || '{}');

        fb.innerHTML = '<span style="color: var(--primary);">Dispatching task...</span>';
        const res = await fetch('/api/tasks', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ name, args, kwargs })
        });
        const data = await res.json();
        fb.innerHTML = `<span style="color: var(--accent);">Task submitted: ${data.task_id}</span>`;
      } catch (err) {
        fb.innerHTML = `<span style="color: var(--danger);">Error: ${err.message}</span>`;
      }
    });

    function renderTopology(localNode, peers) {
      const svg = document.getElementById('topo-svg');
      svg.innerHTML = '';

      const allNodes = [
        { id: localNode.node_id, name: (localNode.name || 'Local') + ' (Self)', state: 'ALIVE', isLocal: true, ...localNode },
        ...peers
      ];

      const count = allNodes.length;
      const radius = 110;
      const positions = [];

      allNodes.forEach((node, idx) => {
        let x = 0, y = 0;
        if (count === 1) {
          x = 0; y = 0;
        } else {
          const angle = (idx / count) * 2 * Math.PI - (Math.PI / 2);
          x = radius * Math.cos(angle);
          y = radius * Math.sin(angle);
        }
        positions.push({ x, y, node });
      });

      // Draw lines between nodes
      for (let i = 0; i < positions.length; i++) {
        for (let j = i + 1; j < positions.length; j++) {
          const line = document.createElementNS('http://www.w3.org/2000/svg', 'line');
          line.setAttribute('x1', positions[i].x);
          line.setAttribute('y1', positions[i].y);
          line.setAttribute('x2', positions[j].x);
          line.setAttribute('y2', positions[j].y);
          line.setAttribute('stroke', 'rgba(59, 130, 246, 0.25)');
          line.setAttribute('stroke-width', '1.5');
          line.setAttribute('stroke-dasharray', '4');
          svg.appendChild(line);
        }
      }

      // Draw node circles
      positions.forEach(p => {
        const g = document.createElementNS('http://www.w3.org/2000/svg', 'g');

        const circle = document.createElementNS('http://www.w3.org/2000/svg', 'circle');
        circle.setAttribute('cx', p.x);
        circle.setAttribute('cy', p.y);
        circle.setAttribute('r', p.node.isLocal ? '18' : '15');
        
        let fillColor = '#10b981';
        if (p.node.state === 'SUSPECT') fillColor = '#f59e0b';
        if (p.node.state === 'DEAD') fillColor = '#ef4444';
        if (p.node.isLocal) fillColor = '#3b82f6';

        circle.setAttribute('fill', fillColor);
        circle.setAttribute('stroke', '#ffffff');
        circle.setAttribute('stroke-width', '2');
        circle.setAttribute('filter', 'drop-shadow(0px 0px 6px ' + fillColor + ')');

        const text = document.createElementNS('http://www.w3.org/2000/svg', 'text');
        text.setAttribute('x', p.x);
        text.setAttribute('y', p.y + (p.node.isLocal ? 32 : 28));
        text.setAttribute('text-anchor', 'middle');
        text.setAttribute('fill', '#f0f3fa');
        text.setAttribute('font-size', '11');
        text.setAttribute('font-family', 'sans-serif');
        text.textContent = p.node.name || p.node.node_id.slice(0, 8);

        g.appendChild(circle);
        g.appendChild(text);
        svg.appendChild(g);
      });
    }

    function updateUI(data) {
      clusterState = data;
      // Header
      document.getElementById('local-node-name').textContent = data.local.name || 'Local Node';
      document.getElementById('local-node-addr').textContent = `${data.local.host}:${data.local.port}`;

      // Metrics
      const alivePeers = (data.peers || []).filter(p => p.state === 'ALIVE');
      document.getElementById('stat-nodes').textContent = (alivePeers.length + 1);

      let running = 0, completed = 0;
      (data.tasks || []).forEach(t => {
        if (t.status === 'RUNNING') running++;
        if (t.status === 'COMPLETED') completed++;
      });
      document.getElementById('stat-running').textContent = running;
      document.getElementById('stat-completed').textContent = completed;
      document.getElementById('stat-capacity').textContent = `${Math.round((data.stats.capacity_ratio || 1.0) * 100)}%`;

      // Render Topology
      renderTopology(data.local, data.peers || []);

      // Render Tasks
      const taskBody = document.getElementById('task-table-body');
      if (data.tasks && data.tasks.length > 0) {
        taskBody.innerHTML = data.tasks.map(t => {
          let resText = t.result !== null ? JSON.stringify(t.result) : (t.error || '-');
          if (resText.length > 35) resText = resText.slice(0, 35) + '...';
          const dur = t.started_at ? ((t.finished_at || (Date.now()/1000)) - t.started_at).toFixed(2) + 's' : '-';
          return `
            <tr>
              <td class="mono">${t.task_id.slice(0, 8)}</td>
              <td><strong>${t.name}</strong></td>
              <td><span class="badge badge-${t.status}">${t.status}</span></td>
              <td class="mono">${t.origin_node ? t.origin_node.slice(0, 8) : '-'}</td>
              <td class="mono">${t.assigned_node ? t.assigned_node.slice(0, 8) : '-'}</td>
              <td>${dur}</td>
              <td class="mono" title="${t.error || JSON.stringify(t.result)}">${resText}</td>
            </tr>
          `;
        }).join('');
      }

      // Render Peers
      const peerBody = document.getElementById('peer-table-body');
      const allRows = [
        {
          name: (data.local.name || 'Local') + ' (Self)',
          node_id: data.local.node_id,
          address: `${data.local.host}:${data.local.port}`,
          state: 'ALIVE',
          active_tasks: data.stats.active_tasks || 0,
          latency_ms: 0,
          last_seen: 'Now'
        },
        ...(data.peers || []).map(p => ({
          name: p.name,
          node_id: p.node_id,
          address: `${p.host}:${p.port}`,
          state: p.state,
          active_tasks: p.active_tasks,
          latency_ms: p.latency_ms,
          last_seen: Math.round(Date.now()/1000 - p.last_seen) + 's ago'
        }))
      ];

      peerBody.innerHTML = allRows.map(p => `
        <tr>
          <td><strong>${p.name}</strong></td>
          <td class="mono">${p.node_id.slice(0, 10)}</td>
          <td class="mono">${p.address}</td>
          <td><span class="badge badge-${p.state}">${p.state}</span></td>
          <td>${p.active_tasks}</td>
          <td>${p.latency_ms} ms</td>
          <td>${p.last_seen}</td>
        </tr>
      `).join('');
    }

    // Connect to SSE event stream
    function setupSSE() {
      const evtSource = new EventSource('/api/events');
      evtSource.onmessage = (e) => {
        try {
          const data = JSON.parse(e.data);
          updateUI(data);
        } catch (err) {}
      };
      evtSource.onerror = () => {
        setTimeout(setupSSE, 3000);
      };
    }

    // Initial fetch fallback
    async function pollStatus() {
      try {
        const res = await fetch('/api/status');
        const data = await res.json();
        updateUI(data);
      } catch (e) {}
    }

    pollStatus();
    setupSSE();
    setInterval(pollStatus, 3000);
  </script>
</body>
</html>
"""


class DashboardServer:
    """Asyncio HTTP Server serving web dashboard and Server-Sent Events (SSE)."""

    def __init__(
        self,
        host: str,
        port: int,
        get_status_cb: Callable[[], Dict[str, Any]],
        submit_task_cb: Callable[[str, List[Any], Dict[str, Any]], Coroutine[Any, Any, str]],
    ) -> None:
        self.host = host
        self.port = port
        self.get_status_cb = get_status_cb
        self.submit_task_cb = submit_task_cb

        self._server: Optional[asyncio.Server] = None
        self._sse_clients: List[asyncio.StreamWriter] = []
        self._sse_broadcast_task: Optional[asyncio.Task] = None
        self._running = False

    async def start(self) -> None:
        self._running = True
        self._server = await asyncio.start_server(
            self._handle_http_client,
            self.host,
            self.port,
        )
        self._sse_broadcast_task = asyncio.create_task(self._sse_heartbeat_loop())
        logger.info(f"Dashboard Web UI available at http://{self.host}:{self.port}")

    async def stop(self) -> None:
        self._running = False
        if self._sse_broadcast_task:
            self._sse_broadcast_task.cancel()
        for writer in self._sse_clients:
            try:
                writer.close()
            except Exception:
                pass
        self._sse_clients.clear()
        if self._server:
            self._server.close()
            await self._server.wait_closed()

    async def _handle_http_client(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        """Parses minimal HTTP/1.1 requests."""
        try:
            line = await reader.readline()
            if not line:
                writer.close()
                return

            req_line = line.decode("utf-8").strip()
            parts = req_line.split(" ")
            if len(parts) < 2:
                writer.close()
                return

            method, path = parts[0], parts[1]

            # Read headers
            headers: Dict[str, str] = {}
            while True:
                h_line = await reader.readline()
                if not h_line or h_line == b"\r\n" or h_line == b"\n":
                    break
                header_text = h_line.decode("utf-8").strip()
                if ":" in header_text:
                    k, v = header_text.split(":", 1)
                    headers[k.strip().lower()] = v.strip()

            if method == "GET" and path == "/":
                content = DASHBOARD_HTML.encode("utf-8")
                writer.write(
                    b"HTTP/1.1 200 OK\r\n"
                    b"Content-Type: text/html; charset=utf-8\r\n"
                    b"Content-Length: " + str(len(content)).encode() + b"\r\n"
                    b"Connection: close\r\n\r\n" + content
                )
                await writer.drain()
                writer.close()

            elif method == "GET" and path == "/api/status":
                status = self.get_status_cb()
                content = json.dumps(status).encode("utf-8")
                writer.write(
                    b"HTTP/1.1 200 OK\r\n"
                    b"Content-Type: application/json\r\n"
                    b"Access-Control-Allow-Origin: *\r\n"
                    b"Content-Length: " + str(len(content)).encode() + b"\r\n"
                    b"Connection: close\r\n\r\n" + content
                )
                await writer.drain()
                writer.close()

            elif method == "POST" and path == "/api/tasks":
                content_len = int(headers.get("content-length", 0))
                body = await reader.readexactly(content_len) if content_len > 0 else b"{}"
                data = json.loads(body.decode("utf-8"))
                name = data.get("name", "echo")
                args = data.get("args", [])
                kwargs = data.get("kwargs", {})

                task_id = await self.submit_task_cb(name, args, kwargs)
                resp = json.dumps({"status": "SUBMITTED", "task_id": task_id}).encode("utf-8")
                writer.write(
                    b"HTTP/1.1 200 OK\r\n"
                    b"Content-Type: application/json\r\n"
                    b"Access-Control-Allow-Origin: *\r\n"
                    b"Content-Length: " + str(len(resp)).encode() + b"\r\n"
                    b"Connection: close\r\n\r\n" + resp
                )
                await writer.drain()
                writer.close()

            elif method == "GET" and path == "/api/events":
                writer.write(
                    b"HTTP/1.1 200 OK\r\n"
                    b"Content-Type: text/event-stream\r\n"
                    b"Cache-Control: no-cache\r\n"
                    b"Connection: keep-alive\r\n"
                    b"Access-Control-Allow-Origin: *\r\n\r\n"
                )
                await writer.drain()
                self._sse_clients.append(writer)

                # Send initial status snapshot immediately
                initial_status = json.dumps(self.get_status_cb())
                writer.write(f"data: {initial_status}\n\n".encode("utf-8"))
                await writer.drain()

            else:
                writer.write(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                await writer.drain()
                writer.close()

        except Exception as e:
            logger.debug(f"Dashboard HTTP error: {e}")
            try:
                writer.close()
            except Exception:
                pass

    async def _sse_heartbeat_loop(self) -> None:
        """Pushes real-time state updates to connected browsers every second."""
        try:
            while self._running:
                await asyncio.sleep(1.0)
                if not self._sse_clients:
                    continue

                status_json = json.dumps(self.get_status_cb())
                data = f"data: {status_json}\n\n".encode("utf-8")

                dead_clients: List[asyncio.StreamWriter] = []
                for client in self._sse_clients:
                    try:
                        client.write(data)
                        await client.drain()
                    except Exception:
                        dead_clients.append(client)

                for dc in dead_clients:
                    if dc in self._sse_clients:
                        self._sse_clients.remove(dc)
        except asyncio.CancelledError:
            pass
