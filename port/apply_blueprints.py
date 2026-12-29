"""Create or update the example blueprints in Port.

Usage: PORT_CLIENT_ID=... PORT_CLIENT_SECRET=... [PORT_BASE_URL=...] python port/apply_blueprints.py
"""

import json
import os
import sys
from pathlib import Path

import httpx

from live_events_to_port.port import PortClient

ORDER = ["githubRepository", "githubPullRequest", "githubWorkflowRun"]  # relation targets first


def main() -> int:
    base = os.environ.get("PORT_BASE_URL", "https://api.port.io").rstrip("/")
    port = PortClient(base, os.environ["PORT_CLIENT_ID"], os.environ["PORT_CLIENT_SECRET"])
    headers = {"Authorization": f"Bearer {port.token()}"}
    with httpx.Client(timeout=15) as http:
        for name in ORDER:
            blueprint = json.loads(
                (Path(__file__).parent / "blueprints" / f"{name}.json").read_text()
            )
            resp = http.post(f"{base}/v1/blueprints", json=blueprint, headers=headers)
            if resp.status_code == 409:
                resp = http.patch(f"{base}/v1/blueprints/{name}", json=blueprint, headers=headers)
            print(f"{name}: {resp.status_code}")
            if not resp.is_success:
                print(resp.text, file=sys.stderr)
                return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
