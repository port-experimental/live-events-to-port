"""Tiny in-memory stand-in for the Port API, for local runs and e2e tests only.

Implements POST /v1/auth/access_token, POST /v1/blueprints/{bp}/entities (upsert+merge)
and GET /v1/blueprints/{bp}/entities. Set MOCK_PORT_FAIL_EVERY=N to answer every Nth
upsert with 429 + Retry-After: 1, which exercises the sink's retry path.
"""

import json
import os
import secrets
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

ENTITIES: dict[tuple[str, str], dict] = {}
TOKENS: set[str] = set()
LOCK = threading.Lock()
FAIL_EVERY = int(os.environ.get("MOCK_PORT_FAIL_EVERY", "0"))
COUNT = {"upserts": 0}


class Handler(BaseHTTPRequestHandler):
    def _send(self, status: int, body: dict, headers: dict | None = None) -> None:
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        for k, v in (headers or {}).items():
            self.send_header(k, v)
        self.end_headers()
        self.wfile.write(data)

    def _json(self) -> dict | None:
        try:
            return json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))))
        except (ValueError, json.JSONDecodeError):
            return None

    def _authorized(self) -> bool:
        auth = self.headers.get("Authorization", "")
        return auth.startswith("Bearer ") and auth[7:] in TOKENS

    def do_POST(self):  # noqa: N802
        url = urlparse(self.path)
        parts = url.path.strip("/").split("/")
        body = self._json()
        if url.path == "/v1/auth/access_token":
            if not body or not body.get("clientId") or not body.get("clientSecret"):
                return self._send(401, {"ok": False, "error": "invalid_credentials"})
            token = secrets.token_hex(16)
            TOKENS.add(token)
            return self._send(
                200, {"ok": True, "accessToken": token, "expiresIn": 10800, "tokenType": "Bearer"}
            )
        if len(parts) == 4 and parts[:2] == ["v1", "blueprints"] and parts[3] == "entities":
            if not self._authorized():
                return self._send(401, {"ok": False, "error": "unauthorized"})
            if parse_qs(url.query).get("upsert") != ["true"]:
                return self._send(409, {"ok": False, "error": "entity_exists"})
            if not isinstance(body, dict) or not body.get("identifier"):
                return self._send(422, {"ok": False, "error": "invalid_request"})
            with LOCK:
                COUNT["upserts"] += 1
                if FAIL_EVERY and COUNT["upserts"] % FAIL_EVERY == 0:
                    return self._send(
                        429, {"ok": False, "error": "rate_limited"}, {"Retry-After": "1"}
                    )
                key = (parts[2], body["identifier"])
                current = ENTITIES.get(key, {"properties": {}, "relations": {}})
                merged = {
                    **current,
                    **body,
                    "properties": {**current["properties"], **body.get("properties", {})},
                    "relations": {**current["relations"], **body.get("relations", {})},
                }
                ENTITIES[key] = merged
            return self._send(201, {"ok": True, "entity": merged})
        return self._send(404, {"ok": False, "error": "not_found"})

    def do_GET(self):  # noqa: N802
        parts = urlparse(self.path).path.strip("/").split("/")
        if parts == ["health"]:
            return self._send(200, {"ok": True})
        if len(parts) == 4 and parts[:2] == ["v1", "blueprints"] and parts[3] == "entities":
            with LOCK:
                found = [e for (bp, _), e in sorted(ENTITIES.items()) if bp == parts[2]]
            return self._send(200, {"ok": True, "entities": found})
        return self._send(404, {"ok": False, "error": "not_found"})

    def log_message(self, fmt, *args):
        print(
            f"mock-port {self.command} {self.path} {args[1] if len(args) > 1 else ''}", flush=True
        )


if __name__ == "__main__":
    port = int(os.environ.get("PORT", "8080"))
    print(f"mock Port API listening on :{port}", flush=True)
    ThreadingHTTPServer(("0.0.0.0", port), Handler).serve_forever()
