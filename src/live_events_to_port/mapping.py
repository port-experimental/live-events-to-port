"""GitHub REST payload -> Avro record -> Port entity.

The Kafka key and the Port entity identifier are the same deterministic string, so
per-entity ordering holds in Kafka and replays overwrite the same Port entity.
"""

import os
import re
from collections.abc import Callable
from dataclasses import dataclass
from importlib import resources

# Port's documented identifier pattern.
IDENTIFIER_RE = re.compile(r"^[A-Za-z0-9@_.+:/=-]+$")
DLQ_TOPIC = "github.dlq.v1"


class MappingError(ValueError):
    """The payload can't become a valid record or entity. Never retried."""


def _identifier(value: str) -> str:
    ident = value.lower()
    if not IDENTIFIER_RE.match(ident) or len(ident) > 1000:
        raise MappingError(f"invalid Port identifier: {value!r}")
    return ident


def _field(payload: dict, key: str):
    try:
        return payload[key]
    except (KeyError, TypeError) as exc:
        raise MappingError(f"missing field {key!r}") from exc


# --- GitHub -> record -------------------------------------------------------


def repository_record(repo: dict) -> dict:
    return {
        "full_name": _field(repo, "full_name"),
        "name": _field(repo, "name"),
        "html_url": _field(repo, "html_url"),
        "description": repo.get("description"),
        "default_branch": repo.get("default_branch"),
        "visibility": repo.get("visibility"),
        "language": repo.get("language"),
        "archived": bool(repo.get("archived", False)),
        "pushed_at": repo.get("pushed_at"),
        "updated_at": _field(repo, "updated_at"),
    }


def pull_request_record(pr: dict) -> dict:
    state = _field(pr, "state")
    if state not in ("open", "closed"):
        raise MappingError(f"unknown pull request state {state!r}")
    return {
        "repository": _field(_field(pr, "base"), "repo")["full_name"],
        "number": int(_field(pr, "number")),
        "title": _field(pr, "title"),
        "state": state,
        "draft": bool(pr.get("draft", False)),
        "author": (pr.get("user") or {}).get("login"),
        "html_url": _field(pr, "html_url"),
        "base_ref": _field(pr, "base")["ref"],
        "head_ref": _field(pr, "head")["ref"],
        "created_at": _field(pr, "created_at"),
        "updated_at": _field(pr, "updated_at"),
        "closed_at": pr.get("closed_at"),
        "merged_at": pr.get("merged_at"),
    }


def workflow_run_record(run: dict) -> dict:
    return {
        "repository": _field(_field(run, "repository"), "full_name"),
        "id": int(_field(run, "id")),
        "name": run.get("name"),
        "run_number": int(_field(run, "run_number")),
        "run_attempt": int(run.get("run_attempt") or 1),
        "event": _field(run, "event"),
        "status": run.get("status"),
        "conclusion": run.get("conclusion"),
        "head_branch": run.get("head_branch"),
        "head_sha": _field(run, "head_sha"),
        "html_url": _field(run, "html_url"),
        "created_at": _field(run, "created_at"),
        "updated_at": _field(run, "updated_at"),
    }


# --- record -> key / Port entity ---------------------------------------------


def repository_key(rec: dict) -> str:
    return _identifier(rec["full_name"])


def pull_request_key(rec: dict) -> str:
    return _identifier(f"{rec['repository']}/pull/{rec['number']}")


def workflow_run_key(rec: dict) -> str:
    return _identifier(f"{rec['repository']}/actions/runs/{rec['id']}")


def repository_entity(rec: dict) -> dict:
    return {
        "identifier": repository_key(rec),
        "title": rec["name"],
        "properties": {
            "url": rec["html_url"],
            "description": rec["description"],
            "defaultBranch": rec["default_branch"],
            "visibility": rec["visibility"],
            "language": rec["language"],
            "archived": rec["archived"],
            "lastPush": rec["pushed_at"],
        },
        "relations": {},
    }


def pull_request_entity(rec: dict) -> dict:
    return {
        "identifier": pull_request_key(rec),
        "title": rec["title"],
        "properties": {
            "url": rec["html_url"],
            "status": "merged" if rec["merged_at"] else rec["state"],
            "author": rec["author"],
            "draft": rec["draft"],
            "baseBranch": rec["base_ref"],
            "headBranch": rec["head_ref"],
            "createdAt": rec["created_at"],
            "updatedAt": rec["updated_at"],
            "closedAt": rec["closed_at"],
            "mergedAt": rec["merged_at"],
        },
        "relations": {"repository": _identifier(rec["repository"])},
    }


def workflow_run_entity(rec: dict) -> dict:
    name = rec["name"] or "workflow"
    return {
        "identifier": workflow_run_key(rec),
        "title": f"{name} #{rec['run_number']}",
        "properties": {
            "url": rec["html_url"],
            "workflowName": rec["name"],
            "status": rec["status"],
            "conclusion": rec["conclusion"],
            "event": rec["event"],
            "branch": rec["head_branch"],
            "headSha": rec["head_sha"],
            "runNumber": rec["run_number"],
            "runAttempt": rec["run_attempt"],
            "createdAt": rec["created_at"],
            "updatedAt": rec["updated_at"],
        },
        "relations": {"repository": _identifier(rec["repository"])},
    }


@dataclass(frozen=True)
class Kind:
    topic: str
    schema_file: str
    blueprint_env: str
    default_blueprint: str
    to_record: Callable[[dict], dict]
    key: Callable[[dict], str]
    to_entity: Callable[[dict], dict]

    def schema(self) -> str:
        return (
            resources.files("live_events_to_port").joinpath("schemas", self.schema_file).read_text()
        )

    def blueprint(self) -> str:
        return os.environ.get(self.blueprint_env, "").strip() or self.default_blueprint


REPOSITORY = Kind(
    "github.repository.v1",
    "repository.avsc",
    "PORT_BLUEPRINT_REPOSITORY",
    "githubRepository",
    repository_record,
    repository_key,
    repository_entity,
)
PULL_REQUEST = Kind(
    "github.pull_request.v1",
    "pull_request.avsc",
    "PORT_BLUEPRINT_PULL_REQUEST",
    "githubPullRequest",
    pull_request_record,
    pull_request_key,
    pull_request_entity,
)
WORKFLOW_RUN = Kind(
    "github.workflow_run.v1",
    "workflow_run.avsc",
    "PORT_BLUEPRINT_WORKFLOW_RUN",
    "githubWorkflowRun",
    workflow_run_record,
    workflow_run_key,
    workflow_run_entity,
)
KINDS = {k.topic: k for k in (REPOSITORY, PULL_REQUEST, WORKFLOW_RUN)}


def to_entity(topic: str, record: dict) -> tuple[str, dict]:
    """Return (blueprint, entity) for a deserialized record from `topic`."""
    kind = KINDS.get(topic)
    if kind is None:
        raise MappingError(f"no mapping for topic {topic!r}")
    try:
        return kind.blueprint(), kind.to_entity(record)
    except (KeyError, TypeError) as exc:
        raise MappingError(f"record does not match {topic}: {exc}") from exc
