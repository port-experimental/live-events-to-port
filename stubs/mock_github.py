"""Serves recorded GitHub REST responses from fixtures/github, with ETags.

GET /orgs/acme/repos -> fixtures/github/orgs/acme/repos.json. Honors If-None-Match
(304) and sends X-Poll-Interval, so the real poller code path runs without a token.
"""

import hashlib
import os
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlparse

ROOT = Path(os.environ.get("FIXTURES_DIR", "fixtures/github")).resolve()
POLL_INTERVAL = os.environ.get("MOCK_GITHUB_POLL_INTERVAL", "5")


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):  # noqa: N802
        if not self.headers.get("Authorization", "").startswith("Bearer "):
            return self._send(401, b'{"message":"Requires authentication"}')
        path = urlparse(self.path).path.strip("/")
        file = (ROOT / f"{path}.json").resolve()
        if ROOT not in file.parents or not file.is_file():
            return self._send(404, b'{"message":"Not Found"}')
        data = file.read_bytes()
        etag = '"' + hashlib.sha1(data).hexdigest() + '"'
        if self.headers.get("If-None-Match") == etag:
            return self._send(304, b"", etag)
        return self._send(200, data, etag)

    def _send(self, status: int, data: bytes, etag: str | None = None) -> None:
        self.send_response(status)
        self.send_header("X-Poll-Interval", POLL_INTERVAL)
        if etag:
            self.send_header("ETag", etag)
        if status != 304:
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        if status != 304:
            self.wfile.write(data)

    def log_message(self, fmt, *args):
        print(
            f"mock-github {self.command} {self.path} {args[1] if len(args) > 1 else ''}", flush=True
        )


if __name__ == "__main__":
    port = int(os.environ.get("PORT", "8090"))
    print(f"mock GitHub API on :{port} serving {ROOT}", flush=True)
    ThreadingHTTPServer(("0.0.0.0", port), Handler).serve_forever()
