"""Безпечне завантаження конфігурації Kafka зі змінних середовища або .env."""

from __future__ import annotations

import os
import json
import warnings
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


PROJECT_DIR = Path(__file__).resolve().parent


def _load_local_env(path: Path) -> None:
    """Завантажує простий KEY=VALUE файл, не перезаписуючи наявні змінні."""
    if not path.exists():
        return

    for raw_line in path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        os.environ.setdefault(key.strip(), value.strip().strip('"').strip("'"))


_load_local_env(PROJECT_DIR / ".env")


def _required(name: str) -> str:
    value = os.getenv(name)
    if not value:
        raise RuntimeError(
            f"Не задано {name}. Створіть локальний .env за зразком .env.example."
        )
    return value


TOPIC_PREFIX = os.getenv("TOPIC_PREFIX", "serhii_pylypenko")
SECURITY_PROTOCOL = os.getenv("KAFKA_SECURITY_PROTOCOL", "SASL_PLAINTEXT")

kafka_config = {
    "bootstrap_servers": [
        server.strip()
        for server in _required("KAFKA_BOOTSTRAP_SERVERS").split(",")
        if server.strip()
    ],
    "username": os.getenv("KAFKA_USERNAME"),
    "password": os.getenv("KAFKA_PASSWORD"),
    "security_protocol": SECURITY_PROTOCOL,
    "sasl_mechanism": os.getenv("KAFKA_SASL_MECHANISM", "PLAIN"),
}

if SECURITY_PROTOCOL.startswith("SASL"):
    kafka_config["username"] = _required("KAFKA_USERNAME")
    kafka_config["password"] = _required("KAFKA_PASSWORD")


def kafka_client_config() -> dict:
    """Спільні параметри підключення для Admin, Producer та Consumer."""
    config = {
        "bootstrap_servers": kafka_config["bootstrap_servers"],
        "security_protocol": kafka_config["security_protocol"],
    }
    if kafka_config["security_protocol"].startswith("SASL"):
        config.update(
            {
                "sasl_mechanism": kafka_config["sasl_mechanism"],
                "sasl_plain_username": kafka_config["username"],
                "sasl_plain_password": kafka_config["password"],
            }
        )
    return config


# Імена трьох топіків домашнього завдання.
BUILDING_SENSORS_TOPIC = f"{TOPIC_PREFIX}_building_sensors"
TEMPERATURE_ALERTS_TOPIC = f"{TOPIC_PREFIX}_temperature_alerts"
HUMIDITY_ALERTS_TOPIC = f"{TOPIC_PREFIX}_humidity_alerts"
ALL_TOPICS = (
    BUILDING_SENSORS_TOPIC,
    TEMPERATURE_ALERTS_TOPIC,
    HUMIDITY_ALERTS_TOPIC,
)


# Спільна JSON-серіалізація для producer і consumer.
warnings.filterwarnings(
    "ignore",
    message=".*does not implement kafka.serializer.*",
    category=DeprecationWarning,
)


def json_serializer(value: Any) -> bytes:
    return json.dumps(value, ensure_ascii=False).encode("utf-8")


def json_deserializer(value: bytes) -> Any:
    return json.loads(value.decode("utf-8"))


def utc_timestamp() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")

