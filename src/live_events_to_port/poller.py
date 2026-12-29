"""Outbound-only GitHub poller: REST list endpoints -> Avro records -> Kafka.

Run exactly one replica. The checkpoint file stores, per endpoint, the ETag and the
newest `updated_at` already delivered, so restarts neither drop nor re-send changes.
"""

import json
import logging
import os
import re
import signal
import tempfile
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta

import httpx

from . import config
from .github import AppInstallationToken, GitHubClient, GitHubError, RateLimited, StaticToken
from .mapping import PULL_REQUEST, REPOSITORY, WORKFLOW_RUN, Kind, MappingError

log = logging.getLogger("live_events_to_port.poller")
REPO_RE = re.compile(r"^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$")


@dataclass(frozen=True)
class Endpoint:
    key: str
    kind: Kind
    path: str
    params: dict
    items_key: str | None
    paging: str  # "all" | "until_older" (sorted by updated desc) | "first_page"
    ts: Callable[[dict], str] = field(compare=False)
    seen_id: Callable[[dict], object] = field(default=lambda item: item["id"], compare=False)


def _updated(item: dict) -> str:
    return item["updated_at"]


def _repo_ts(item: dict) -> str:
    return max(item["updated_at"], item.get("pushed_at") or "")


def _run_seen_id(item: dict) -> str:
    return f"{item['id']}:{item.get('status')}:{item.get('conclusion')}"


def repos_endpoint(org: str) -> Endpoint:
    return Endpoint(
        f"{org}:repos",
        REPOSITORY,
        f"/orgs/{org}/repos",
        {"sort": "updated", "direction": "desc", "per_page": 100},
        None,
        "all",
        _repo_ts,
    )


def repo_endpoints(full_name: str) -> list[Endpoint]:
    return [
        Endpoint(
            f"{full_name}:pulls",
            PULL_REQUEST,
            f"/repos/{full_name}/pulls",
            {"state": "all", "sort": "updated", "direction": "desc", "per_page": 100},
            None,
            "until_older",
            _updated,
        ),
        # Listed newest-created first, so only the first page is checked for updates.
        Endpoint(
            f"{full_name}:runs",
            WORKFLOW_RUN,
            f"/repos/{full_name}/actions/runs",
            {"per_page": 100},
            "workflow_runs",
            "first_page",
            _updated,
            _run_seen_id,
        ),
    ]


def select_new(
    items: list[dict], ts, since: str | None, seen: set, seen_id=lambda item: item["id"]
) -> tuple[list[dict], bool]:
    """Items changed after the cursor, and whether an already-delivered item was seen."""
    fresh, reached_old = [], False
    for item in items:
        t = ts(item)
        if since is None or t > since or (t == since and seen_id(item) not in seen):
            fresh.append(item)
        else:
            reached_old = True
    return fresh, reached_old


def advance(
    since: str | None, seen: set, delivered: list[dict], ts, seen_id=lambda item: item["id"]
) -> tuple[str | None, set]:
    if not delivered:
        return since, seen
    newest = max(ts(i) for i in delivered)
    if since is not None and newest < since:
        return since, seen
    ids = {seen_id(i) for i in delivered if ts(i) == newest}
    return newest, (ids | seen) if newest == since else ids


class Checkpoints:
    """JSON file written atomically (temp file + fsync + rename)."""

    def __init__(self, path: str):
        self.path = path
        try:
            with open(path) as fh:
                self._data = json.load(fh)
        except FileNotFoundError:
            self._data = {}

    def get(self, key: str) -> dict | None:
        return self._data.get(key)

    def put(self, key: str, state: dict) -> None:
        self._data[key] = state
        directory = os.path.dirname(os.path.abspath(self.path))
        fd, tmp = tempfile.mkstemp(dir=directory, prefix=".checkpoints-")
        try:
            with os.fdopen(fd, "w") as fh:
                json.dump(self._data, fh, sort_keys=True)
                fh.flush()
                os.fsync(fh.fileno())
            os.replace(tmp, self.path)
        except BaseException:
            os.unlink(tmp)
            raise


class Poller:
    def __init__(
        self,
        gh: GitHubClient,
        emit,
        flush,
        checkpoints: Checkpoints,
        org: str,
        repos: list[str],
        interval: float,
        backfill_since: str,
        stop: threading.Event,
        clock=time.monotonic,
    ):
        self.gh, self.emit, self.flush, self.checkpoints = gh, emit, flush, checkpoints
        self.org, self.interval, self.backfill_since = org, interval, backfill_since
        self.explicit_repos = bool(repos)
        self.repos = list(repos)
        self.stop, self.clock = stop, clock
        self.next_due: dict[str, float] = {}

    def endpoints(self) -> list[Endpoint]:
        eps = [repos_endpoint(self.org)]
        for name in self.repos:
            eps += repo_endpoints(name)
        return eps

    def poll(self, ep: Endpoint) -> int:
        """Poll one endpoint, deliver changes, then checkpoint. Returns records emitted."""
        default_since = None if ep.kind is REPOSITORY else self.backfill_since
        state = self.checkpoints.get(ep.key) or {"since": default_since, "seen": []}
        since, seen = state.get("since"), set(state.get("seen", []))
        # Repo discovery needs the full list, which isn't kept across restarts.
        discovering = ep.kind is REPOSITORY and not self.explicit_repos and not self.repos
        etag = None if discovering else state.get("etag")

        page = self.gh.get(ep.path, ep.params, etag)
        interval = max(self.interval, page.poll_interval or 0)
        self.next_due[ep.key] = self.clock() + interval
        if page.status == 304:
            return 0
        first_etag, fresh, listed = page.etag, [], []
        allowed = {r.lower() for r in self.repos} if self.explicit_repos else None
        while True:
            items = page.body.get(ep.items_key) if ep.items_key else page.body
            if not isinstance(items, list):
                raise GitHubError(f"unexpected response shape from {ep.path}")
            if ep.kind is REPOSITORY and allowed is not None:
                items = [i for i in items if i.get("full_name", "").lower() in allowed]
            listed += items
            new, reached_old = select_new(items, ep.ts, since, seen, ep.seen_id)
            fresh += new
            if ep.paging == "first_page" or (ep.paging == "until_older" and reached_old):
                break
            if not page.next_url:
                break
            page = self.gh.get(page.next_url)

        delivered = []
        for item in fresh:
            try:
                record = ep.kind.to_record(item)
                key = ep.kind.key(record)
            except MappingError as exc:
                log.warning("skipping unmappable %s item id=%s: %s", ep.path, item.get("id"), exc)
                continue
            self.emit(ep.kind, key, record)
            delivered.append(item)
        self.flush()  # raises if any record wasn't acknowledged: cursor stays put

        since, seen = advance(since, seen, delivered, ep.ts, ep.seen_id)
        self.checkpoints.put(ep.key, {"etag": first_etag, "since": since, "seen": sorted(seen)})
        if ep.kind is REPOSITORY and not self.explicit_repos:
            self.repos = sorted(i["full_name"] for i in listed if not i.get("archived"))
        if delivered:
            log.info("%s: emitted %d", ep.key, len(delivered))
        return len(delivered)

    def run(self) -> None:
        while not self.stop.is_set():
            for ep in self.endpoints():
                if self.stop.is_set() or self.next_due.get(ep.key, 0) > self.clock():
                    continue
                try:
                    self.poll(ep)
                except RateLimited as exc:
                    log.warning("%s", exc)
                    self.stop.wait(exc.wait)
                    break
                except GitHubError as exc:
                    log.warning("%s: %s", ep.key, exc)
                    self.next_due[ep.key] = self.clock() + self.interval
            self.stop.wait(1.0)


class DeliveryError(Exception):
    pass


class KafkaEmitter:
    """Avro-serializes records and produces them keyed by Port identifier."""

    def __init__(self, producer, registry_client, auto_register: bool):
        from confluent_kafka.schema_registry.avro import AvroSerializer
        from confluent_kafka.serialization import StringSerializer

        self.producer = producer
        self._key = StringSerializer("utf_8")
        conf = {"auto.register.schemas": auto_register, "normalize.schemas": True}
        self._value = {}
        for kind in (REPOSITORY, PULL_REQUEST, WORKFLOW_RUN):
            self._value[kind.topic] = AvroSerializer(registry_client, kind.schema(), conf=conf)
        self._errors: list[str] = []

    def _on_delivery(self, err, msg) -> None:
        if err is not None:
            self._errors.append(f"{msg.topic()}: {err}")

    def emit(self, kind: Kind, key: str, record: dict) -> None:
        from confluent_kafka.serialization import MessageField, SerializationContext

        value = self._value[kind.topic](
            record, SerializationContext(kind.topic, MessageField.VALUE)
        )
        while True:
            try:
                self.producer.produce(
                    kind.topic, key=self._key(key), value=value, on_delivery=self._on_delivery
                )
                break
            except BufferError:
                self.producer.poll(1.0)
        self.producer.poll(0)

    def flush(self) -> None:
        remaining = self.producer.flush(30)
        errors, self._errors = self._errors, []
        if remaining or errors:
            raise DeliveryError(f"{remaining} undelivered, errors: {errors[:5]}")


def _token_provider(api_url: str, http: httpx.Client):
    app_id = config.optional("GITHUB_APP_ID")
    if app_id:
        key = config.optional("GITHUB_APP_PRIVATE_KEY")
        key_file = config.optional("GITHUB_APP_PRIVATE_KEY_FILE")
        if not key and key_file:
            with open(key_file) as fh:
                key = fh.read()
        if not key:
            raise config.ConfigError("GITHUB_APP_PRIVATE_KEY or GITHUB_APP_PRIVATE_KEY_FILE needed")
        return AppInstallationToken(
            api_url, app_id, config.required("GITHUB_APP_INSTALLATION_ID"), key, http
        )
    return StaticToken(config.required("GITHUB_TOKEN"))


def main() -> None:
    from confluent_kafka import Producer
    from confluent_kafka.schema_registry import SchemaRegistryClient

    logging.basicConfig(
        level=config.optional("LOG_LEVEL", "INFO"),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    org = config.required("GITHUB_ORG")
    repos = [r.strip() for r in config.optional("GITHUB_REPOS").split(",") if r.strip()]
    for r in repos:
        if not REPO_RE.match(r):
            raise config.ConfigError(f"GITHUB_REPOS entry {r!r} is not owner/name")
    api_url = config.optional("GITHUB_API_URL", "https://api.github.com")
    backfill = datetime.now(UTC) - timedelta(days=config.number("BACKFILL_DAYS", 7))
    http = httpx.Client(timeout=httpx.Timeout(15.0, connect=5.0))

    producer = Producer(
        config.kafka()
        | {"enable.idempotence": True, "acks": "all", "compression.type": "zstd", "linger.ms": 50}
    )
    emitter = KafkaEmitter(
        producer,
        SchemaRegistryClient(config.schema_registry()),
        config.optional("AVRO_AUTO_REGISTER", "false").lower() == "true",
    )
    stop = threading.Event()
    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, lambda *_: stop.set())
    poller = Poller(
        GitHubClient(api_url, _token_provider(api_url, http), http),
        emitter.emit,
        emitter.flush,
        Checkpoints(config.optional("CHECKPOINT_FILE", "/data/checkpoints.json")),
        org,
        repos,
        config.number("POLL_INTERVAL_SECONDS", 60, minimum=1),
        backfill.strftime("%Y-%m-%dT%H:%M:%SZ"),
        stop,
    )
    log.info("polling org=%s repos=%s", org, repos or "<discovered>")
    poller.run()
    emitter.flush()
    log.info("stopped")


if __name__ == "__main__":
    main()
