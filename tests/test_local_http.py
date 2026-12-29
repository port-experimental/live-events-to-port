"""Wire-level tests: real HTTP against the stub servers, real Avro serdes against an
in-memory Schema Registry. No Kafka broker or network needed."""

import os
import threading
from http.server import ThreadingHTTPServer
from pathlib import Path

import httpx
import pytest
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import MessageField, SerializationContext

from live_events_to_port.github import GitHubClient, StaticToken
from live_events_to_port.mapping import to_entity
from live_events_to_port.poller import Checkpoints, KafkaEmitter, Poller
from live_events_to_port.port import PortClient

ROOT = Path(__file__).resolve().parent.parent
os.environ.setdefault("FIXTURES_DIR", str(ROOT / "fixtures" / "github"))
from stubs import mock_github, mock_port  # noqa: E402


@pytest.fixture
def server():
    started = []

    def start(handler):
        srv = ThreadingHTTPServer(("127.0.0.1", 0), handler)
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        started.append(srv)
        return f"http://127.0.0.1:{srv.server_address[1]}"

    yield start
    for srv in started:
        srv.shutdown()


class CapturingProducer:
    def __init__(self):
        self.messages = []

    def produce(self, topic, key, value, on_delivery):
        self.messages.append((topic, key, value))
        on_delivery(None, None)

    def poll(self, timeout):
        return 0

    def flush(self, timeout):
        return 0


def test_poller_to_avro_to_port_over_http(server, tmp_path):
    gh_url, port_url = server(mock_github.Handler), server(mock_port.Handler)
    registry = SchemaRegistryClient.new_client({"url": "mock://local-test"})
    producer = CapturingProducer()
    emitter = KafkaEmitter(producer, registry, auto_register=True)
    http = httpx.Client(timeout=5)
    poller = Poller(
        GitHubClient(gh_url, StaticToken("fake"), http),
        emitter.emit,
        emitter.flush,
        Checkpoints(str(tmp_path / "cp.json")),
        "acme",
        [],
        interval=60,
        backfill_since="2000-01-01T00:00:00Z",
        stop=threading.Event(),
    )

    # Discover repos, then poll every endpoint once.
    for ep in poller.endpoints():
        poller.poll(ep)
    for ep in poller.endpoints()[1:]:
        poller.poll(ep)
    assert len(producer.messages) == 3 + 4 + 3

    # Second pass: mock GitHub answers 304 to every conditional request.
    before = len(producer.messages)
    for ep in poller.endpoints():
        assert poller.poll(ep) == 0
    assert len(producer.messages) == before

    deserialize = AvroDeserializer(registry)
    port = PortClient(port_url, "client", "secret")
    for topic, key, value in producer.messages:
        record = deserialize(value, SerializationContext(topic, MessageField.VALUE))
        blueprint, entity = to_entity(topic, record)
        assert entity["identifier"] == key.decode()
        port.upsert(blueprint, entity)

    def ids(bp):
        resp = httpx.get(f"{port_url}/v1/blueprints/{bp}/entities").json()
        return sorted(e["identifier"] for e in resp["entities"])

    assert ids("githubRepository") == ["acme/legacy-batch", "acme/payments-api", "acme/web-portal"]
    assert len(ids("githubPullRequest")) == 4
    assert "acme/payments-api/actions/runs/90001" in ids("githubWorkflowRun")


def test_mock_port_rejects_missing_token(server):
    url = server(mock_port.Handler)
    resp = httpx.post(f"{url}/v1/blueprints/x/entities?upsert=true", json={"identifier": "a"})
    assert resp.status_code == 401
