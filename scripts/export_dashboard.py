
import json
import os
from pathlib import Path

from meshweaver.dashboard import DASHBOARD_HTML

ROOT = Path(__file__).resolve().parent.parent
OUTPUT = ROOT / "public" / "index.html"

api_url = os.environ.get("MESHWEAVER_API_URL", "").rstrip("/")

if not api_url:
    raise SystemExit(
        "Set MESHWEAVER_API_URL to your deployed backend URL first."
    )

html = DASHBOARD_HTML

# Configure dashboard API endpoints
html = html.replace(
    "<script>",
    "<script>\nconst API_BASE = " + json.dumps(api_url) + ";\n",
    1
)

html = html.replace("fetch('/api/tasks'", "fetch(API_BASE + '/api/tasks'")
html = html.replace("fetch('/api/status'", "fetch(API_BASE + '/api/status'")
html = html.replace("new EventSource('/api/events')",
                    "new EventSource(API_BASE + '/api/events')")

OUTPUT.parent.mkdir(parents=True, exist_ok=True)
OUTPUT.write_text(html, encoding="utf-8")

print(f"Dashboard exported successfully: {OUTPUT}")
