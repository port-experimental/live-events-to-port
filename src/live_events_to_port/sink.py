"""Kafka -> Port sink: at-least-once, idempotent upserts, retries, DLQ, rate limit."""

import logging
import signal
import threading

from . import config, mapping
from .port import PortAuthError, PortClient, PortConfigError, PortError
from .retry import Stopped, TokenBucket, backoff_delay

log = logging.getLogger("live_events_to_port.sink")


class RetriesExhausted(Exception):
    pass


def upsert_with_retries(
    port,
    bucket: TokenBucket,
    blueprint: str,
    entity: dict,
    stop: threading.Event,
    attempts: int,
    base: float,
    cap: float,
    delay=backoff_delay,
) -> None:
    """Retry retryable Port errors with jittered backoff, honoring Retry-After.

    Raises PortError for non-retryable failures, RetriesExhausted after `attempts`,
    Stopped on shutdown.
    """
    for attempt in range(attempts):
        bucket.acquire(stop)
        try:
            port.upsert(blueprint, entity)
            return
        except PortError as exc:
            if not exc.retryable:
                raise
            wait = max(exc.retry_after or 0.0, delay(attempt, base, cap))
            log.warning(
                "retryable Port error (attempt %d/%d, sleeping %.1fs): %s",
                attempt + 1,
                attempts,
                wait,
                exc,
            )
            if stop.wait(wait):
                raise Stopped() from exc
    raise RetriesExhausted(f"gave up after {attempts} attempts")


class Processor:
    """Handles one message: deserialize, map, upsert, DLQ, commit."""

    def __init__(
        self,
        consumer,
        producer,
        deserialize,
        port,
        bucket: TokenBucket,
        stop: threading.Event,
        attempts: int = 6,
        base: float = 0.5,
        cap: float = 30.0,
    ):
        self.consumer, self.producer, self.deserialize = consumer, producer, deserialize
        self.port, self.bucket, self.stop = port, bucket, stop
        self.attempts, self.base, self.cap = attempts, base, cap

    def handle(self, msg) -> str:
        """Returns the outcome: upserted, skipped, dlq, requeued or stopped."""
        try:
            record = self.deserialize(msg)
        except Exception as exc:  # any undecodable payload is poison
            return self._dead_letter(msg, "deserialization", exc)
        if record is None:
            self._commit(msg)  # tombstone: deletes aren't modelled in this example
            return "skipped"
        try:
            blueprint, entity = mapping.to_entity(msg.topic(), record)
        except mapping.MappingError as exc:
            return self._dead_letter(msg, "mapping", exc)
        try:
            upsert_with_retries(
                self.port,
                self.bucket,
                blueprint,
                entity,
                self.stop,
                self.attempts,
                self.base,
                self.cap,
            )
        except PortError as exc:
            return self._dead_letter(msg, "port_rejected", exc, exc.status)
        except RetriesExhausted:
            # Port is unhealthy. Rewind so this message is retried; nothing is lost.
            from confluent_kafka import TopicPartition

            self.consumer.seek(TopicPartition(msg.topic(), msg.partition(), msg.offset()))
            return "requeued"
        except Stopped:
            return "stopped"  # not committed: redelivered after restart
        self._commit(msg)
        return "upserted"

    def _commit(self, msg) -> None:
        self.consumer.commit(message=msg, asynchronous=False)

    def _dead_letter(self, msg, kind: str, exc: Exception, status: int | None = None) -> str:
        headers = [
            ("x-error-type", kind),
            ("x-error-message", str(exc)[:1000]),
            ("x-source-topic", msg.topic()),
            ("x-source-partition", str(msg.partition())),
            ("x-source-offset", str(msg.offset())),
        ]
        if status is not None:
            headers.append(("x-http-status", str(status)))
        errors = []
        self.producer.produce(
            mapping.DLQ_TOPIC,
            key=msg.key(),
            value=msg.value(),
            headers=headers,
            on_delivery=lambda err, _m: err and errors.append(err),
        )
        if self.producer.flush(30) or errors:
            raise RuntimeError(f"DLQ write failed: {errors}")  # crash rather than lose it
        log.error(
            "sent %s[%d]@%d to DLQ (%s): %s", msg.topic(), msg.partition(), msg.offset(), kind, exc
        )
        self._commit(msg)
        return "dlq"


def main() -> None:
    from confluent_kafka import Consumer, KafkaException, Producer
    from confluent_kafka.schema_registry import SchemaRegistryClient
    from confluent_kafka.schema_registry.avro import AvroDeserializer
    from confluent_kafka.serialization import MessageField, SerializationContext

    logging.basicConfig(
        level=config.optional("LOG_LEVEL", "INFO"),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    kafka = config.kafka()
    consumer = Consumer(
        kafka
        | {
            "group.id": config.optional("KAFKA_GROUP_ID", "live-events-to-port-sink"),
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
            "max.poll.interval.ms": 600000,  # covers a full retry cycle
        }
    )
    producer = Producer(kafka | {"enable.idempotence": True, "acks": "all"})
    avro = AvroDeserializer(SchemaRegistryClient(config.schema_registry()))
    port = PortClient(
        config.optional("PORT_BASE_URL", "https://api.port.io"),
        config.required("PORT_CLIENT_ID"),
        config.required("PORT_CLIENT_SECRET"),
    )
    bucket = TokenBucket(
        config.number("PORT_RATE_LIMIT_RPS", 25, minimum=0.1),
        config.number("PORT_RATE_LIMIT_BURST", 50, minimum=1),
    )
    stop = threading.Event()
    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, lambda *_: stop.set())

    def deserialize(msg):
        return avro(msg.value(), SerializationContext(msg.topic(), MessageField.VALUE))

    processor = Processor(
        consumer,
        producer,
        deserialize,
        port,
        bucket,
        stop,
        attempts=int(config.number("RETRY_MAX_ATTEMPTS", 6, minimum=1)),
        base=config.number("RETRY_BASE_SECONDS", 0.5),
        cap=config.number("RETRY_MAX_SECONDS", 30),
    )
    consumer.subscribe(list(mapping.KINDS))
    log.info("consuming %s", list(mapping.KINDS))
    try:
        while not stop.is_set():
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().fatal():
                    raise KafkaException(msg.error())
                log.warning("consumer error: %s", msg.error())
                continue
            processor.handle(msg)
    except (PortAuthError, PortConfigError):
        log.exception("Port auth or configuration error; exiting")
        raise
    finally:
        consumer.close()
        producer.flush(10)
        log.info("stopped")


if __name__ == "__main__":
    main()
