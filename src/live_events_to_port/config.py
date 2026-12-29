"""Environment-variable config shared by the poller and the sink."""

import os


class ConfigError(ValueError):
    pass


def required(name: str) -> str:
    value = os.environ.get(name, "").strip()
    if not value:
        raise ConfigError(f"{name} is required")
    return value


def optional(name: str, default: str = "") -> str:
    return os.environ.get(name, default).strip()


def number(name: str, default: float, minimum: float = 0) -> float:
    raw = os.environ.get(name, "").strip()
    try:
        value = float(raw) if raw else default
    except ValueError as exc:
        raise ConfigError(f"{name} must be a number, got {raw!r}") from exc
    if value < minimum:
        raise ConfigError(f"{name} must be >= {minimum}, got {value}")
    return value


def kafka() -> dict:
    """librdkafka client config. SASL/PLAIN over TLS when an API key is set (Confluent Cloud)."""
    conf = {"bootstrap.servers": required("KAFKA_BOOTSTRAP_SERVERS")}
    key = optional("KAFKA_API_KEY")
    if key:
        conf |= {
            "security.protocol": "SASL_SSL",
            "sasl.mechanisms": "PLAIN",
            "sasl.username": key,
            "sasl.password": required("KAFKA_API_SECRET"),
        }
    return conf


def schema_registry() -> dict:
    conf = {"url": required("SCHEMA_REGISTRY_URL")}
    key = optional("SCHEMA_REGISTRY_API_KEY")
    if key:
        conf["basic.auth.user.info"] = f"{key}:{required('SCHEMA_REGISTRY_API_SECRET')}"
    return conf
