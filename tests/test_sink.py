import threading

import pytest

from live_events_to_port import mapping
from live_events_to_port.port import PortConfigError, PortError
from live_events_to_port.retry import TokenBucket
from live_events_to_port.sink import Processor

REC = {
    "full_name": "acme/api",
    "name": "api",
    "html_url": "https://github.com/acme/api",
    "description": None,
    "default_branch": "main",
    "visibility": "private",
    "language": "Go",
    "archived": False,
    "pushed_at": None,
    "updated_at": "2026-12-28T10:00:00Z",
}


class Msg:
    def __init__(self, value=b"avro", topic="github.repository.v1"):
        self._value, self._topic = value, topic

    def topic(self):
        return self._topic

    def partition(self):
        return 2

    def offset(self):
        return 17

    def key(self):
        return b"acme/api"

    def value(self):
        return self._value


class FakeConsumer:
    def __init__(self):
        self.commits, self.seeks = [], []

    def commit(self, message, asynchronous):
        assert asynchronous is False
        self.commits.append(message.offset())

    def seek(self, tp):
        self.seeks.append((tp.topic, tp.partition, tp.offset))


class FakeProducer:
    def __init__(self, fail=False):
        self.sent, self.fail = [], fail

    def produce(self, topic, key, value, headers, on_delivery):
        self.sent.append({"topic": topic, "key": key, "value": value, "headers": dict(headers)})
        on_delivery("broker down" if self.fail else None, None)

    def flush(self, timeout):
        return 0


class FakePort:
    def __init__(self, *results):
        self.results, self.calls = list(results), []

    def upsert(self, blueprint, entity):
        self.calls.append((blueprint, entity["identifier"]))
        result = self.results.pop(0) if self.results else None
        if isinstance(result, Exception):
            raise result


class RecordingStop(threading.Event):
    def __init__(self, stop_after_waits=None):
        super().__init__()
        self.waits, self.stop_after = [], stop_after_waits

    def wait(self, timeout=None):
        self.waits.append(timeout)
        if self.stop_after is not None and len(self.waits) >= self.stop_after:
            self.set()
        return self.is_set()


def processor(port, deserialize=lambda m: dict(REC), producer=None, stop=None, attempts=3):
    consumer, producer = FakeConsumer(), producer or FakeProducer()
    p = Processor(
        consumer,
        producer,
        deserialize,
        port,
        TokenBucket(1000, 1000),
        stop or RecordingStop(),
        attempts=attempts,
        base=0.01,
        cap=0.1,
    )
    return p, consumer, producer


def test_success_upserts_then_commits():
    port = FakePort()
    p, consumer, producer = processor(port)
    assert p.handle(Msg()) == "upserted"
    assert port.calls == [("githubRepository", "acme/api")]
    assert consumer.commits == [17] and producer.sent == []


def test_undeserializable_message_goes_to_dlq_with_headers():
    def boom(msg):
        raise ValueError("unknown magic byte")

    port = FakePort()
    p, consumer, producer = processor(port, deserialize=boom)
    assert p.handle(Msg(b"garbage")) == "dlq"
    assert port.calls == []
    (dlq,) = producer.sent
    assert dlq["topic"] == mapping.DLQ_TOPIC and dlq["value"] == b"garbage"
    assert dlq["key"] == b"acme/api"
    assert dlq["headers"]["x-error-type"] == "deserialization"
    assert dlq["headers"]["x-source-topic"] == "github.repository.v1"
    assert dlq["headers"]["x-source-offset"] == "17"
    assert consumer.commits == [17]


def test_mapping_error_goes_to_dlq():
    p, consumer, producer = processor(FakePort(), deserialize=lambda m: {"name": "x"})
    assert p.handle(Msg()) == "dlq"
    assert producer.sent[0]["headers"]["x-error-type"] == "mapping"


def test_non_retryable_4xx_goes_to_dlq_without_retry():
    port = FakePort(PortError("bad", status=422, retryable=False))
    p, consumer, producer = processor(port)
    assert p.handle(Msg()) == "dlq"
    assert len(port.calls) == 1
    assert producer.sent[0]["headers"]["x-http-status"] == "422"
    assert consumer.commits == [17]


def test_retryable_error_retries_and_honors_retry_after():
    stop = RecordingStop()
    port = FakePort(PortError("slow down", status=429, retryable=True, retry_after=5.0), None)
    p, consumer, _ = processor(port, stop=stop)
    assert p.handle(Msg()) == "upserted"
    assert len(port.calls) == 2
    assert stop.waits == [5.0]
    assert consumer.commits == [17]


def test_exhausted_retries_rewind_without_commit():
    port = FakePort(*[PortError("down", status=503, retryable=True)] * 3)
    p, consumer, producer = processor(port, attempts=3)
    assert p.handle(Msg()) == "requeued"
    assert consumer.commits == [] and producer.sent == []
    assert consumer.seeks == [("github.repository.v1", 2, 17)]


def test_shutdown_during_backoff_does_not_commit():
    stop = RecordingStop(stop_after_waits=1)
    port = FakePort(PortError("down", status=503, retryable=True))
    p, consumer, _ = processor(port, stop=stop)
    assert p.handle(Msg()) == "stopped"
    assert consumer.commits == []


def test_tombstone_is_committed_and_skipped():
    port = FakePort()
    p, consumer, _ = processor(port, deserialize=lambda m: None)
    assert p.handle(Msg(None)) == "skipped"
    assert port.calls == [] and consumer.commits == [17]


def test_failed_dlq_write_raises_instead_of_committing():
    def boom(msg):
        raise ValueError("bad")

    p, consumer, _ = processor(FakePort(), deserialize=boom, producer=FakeProducer(fail=True))
    with pytest.raises(RuntimeError):
        p.handle(Msg())
    assert consumer.commits == []


def test_port_config_error_propagates_without_dlq_or_commit():
    port = FakePort(PortConfigError("missing blueprint"))
    p, consumer, producer = processor(port)
    with pytest.raises(PortConfigError):
        p.handle(Msg())
    assert producer.sent == [] and consumer.commits == []
