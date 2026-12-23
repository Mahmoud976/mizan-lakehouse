"""A stand-in vendor API.

Serves the FX rates and carrier service levels the pipeline reads over HTTP, with
the same ``since`` / ``limit`` contract a real vendor would use, so the connector's
cursor logic is exercised for real. Point ``MIZAN_API_BASE`` at a different host to
read a real API instead - the connector does not change.
"""
from __future__ import annotations

import json
import os
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

DATA_DIR = os.environ.get("MIZAN_API_DATA", "/opt/mizan/data/api")
DATE_COLUMN = {"fx": "rate_date", "carriers": "effective_from"}


def load(endpoint: str) -> list[dict]:
    path = os.path.join(DATA_DIR, f"{endpoint}.json")
    if not os.path.exists(path):
        return []
    with open(path, encoding="utf-8") as handle:
        return json.load(handle)


class Handler(BaseHTTPRequestHandler):
    def _send(self, payload: dict, status: int = 200) -> None:
        body = json.dumps(payload).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self) -> None:  # noqa: N802 - http.server API
        parsed = urlparse(self.path)
        if parsed.path == "/health":
            return self._send({"status": "ok"})
        parts = parsed.path.strip("/").split("/")
        if len(parts) != 2 or parts[0] != "v1" or parts[1] not in DATE_COLUMN:
            return self._send({"error": "not found"}, 404)
        endpoint = parts[1]
        query = parse_qs(parsed.query)
        since = query.get("since", [None])[0]
        limit = int(query.get("limit", ["500"])[0])
        rows = load(endpoint)
        if since:
            rows = [row for row in rows if row[DATE_COLUMN[endpoint]] > since]
        page = rows[:limit]
        self._send({"data": page, "next": page[-1][DATE_COLUMN[endpoint]] if page else since, "count": len(page)})

    def log_message(self, fmt: str, *args) -> None:  # keep the container logs readable
        return


if __name__ == "__main__":
    port = int(os.environ.get("PORT", "8000"))
    print(f"mock vendor API on :{port} (data dir {DATA_DIR})", flush=True)
    ThreadingHTTPServer(("0.0.0.0", port), Handler).serve_forever()
