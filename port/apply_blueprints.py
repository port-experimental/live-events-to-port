"""Create or update the example blueprints in Port.

Usage: PORT_CLIENT_ID=... PORT_CLIENT_SECRET=... [PORT_BASE_URL=...] python port/apply_blueprints.py
"""

import json
import os
import sys
from pathlib import Path

import httpx

from live_events_to_port.mapping import PULL_REQUEST, REPOSITORY, WORKFLOW_RUN
from live_events_to_port.port import PortClient

BLUEPRINTS = [
    ("githubRepository", REPOSITORY),
    ("githubPullRequest", PULL_REQUEST),
    ("githubWorkflowRun", WORKFLOW_RUN),
]  # relation targets first


def load_blueprint(default_name: str, ident: str, repo_ident: str) -> dict:
    blueprint = json.loads(
        (Path(__file__).parent / "blueprints" / f"{default_name}.json").read_text()
    )
    blueprint["identifier"] = ident
    for rel in blueprint.get("relations", {}).values():
        if rel.get("target") == "githubRepository":
            rel["target"] = repo_ident
    return blueprint


def main() -> int:
    base = os.environ.get("PORT_BASE_URL", "https://api.port.io").rstrip("/")
    port = PortClient(base, os.environ["PORT_CLIENT_ID"], os.environ["PORT_CLIENT_SECRET"])
    headers = {"Authorization": f"Bearer {port.token()}"}
    repo_ident = REPOSITORY.blueprint()
    with httpx.Client(timeout=15) as http:
        for default_name, kind in BLUEPRINTS:
            ident = kind.blueprint()
            blueprint = load_blueprint(default_name, ident, repo_ident)
            resp = http.post(f"{base}/v1/blueprints", json=blueprint, headers=headers)
            if resp.status_code == 409:
                resp = http.patch(f"{base}/v1/blueprints/{ident}", json=blueprint, headers=headers)
            print(f"{ident}: {resp.status_code}")
            if not resp.is_success:
                print(resp.text, file=sys.stderr)
                return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
