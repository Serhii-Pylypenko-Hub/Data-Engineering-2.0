"""Етап 5: читання та виведення температурних і вологісних сповіщень."""

from __future__ import annotations

import argparse
import re

from kafka import KafkaConsumer

from configs import (
    HUMIDITY_ALERTS_TOPIC,
    TEMPERATURE_ALERTS_TOPIC,
    TOPIC_PREFIX,
    json_deserializer,
    kafka_client_config,
)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Читання Kafka-сповіщень")
    parser.add_argument("--run-id", help="Показувати сповіщення лише цього запуску")
    parser.add_argument("--max-alerts", type=int, default=0, help="0 = до завершення timeout")
    parser.add_argument("--idle-timeout", type=int, default=10, help="Час очікування, с")
    return parser.parse_args()


def _safe_group_suffix(value: str | None) -> str:
    return re.sub(r"[^a-zA-Z0-9_.-]", "_", value or "default")


def run_alert_consumer(run_id: str | None, max_alerts: int, idle_timeout: int) -> int:
    topics = [TEMPERATURE_ALERTS_TOPIC, HUMIDITY_ALERTS_TOPIC]
    consumer = KafkaConsumer(
        *topics,
        **kafka_client_config(),
        client_id=f"{TOPIC_PREFIX}_final_consumer",
        group_id=f"{TOPIC_PREFIX}_alerts_{_safe_group_suffix(run_id)}",
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        key_deserializer=lambda value: value.decode("utf-8") if value else None,
        value_deserializer=json_deserializer,
        consumer_timeout_ms=idle_timeout * 1000,
    )

    received = 0
    print(f"ALERT CONSUMER START topics={topics} run_id={run_id or 'ALL'}", flush=True)
    try:
        for record in consumer:
            alert = record.value
            if run_id and alert.get("run_id") != run_id:
                continue

            received += 1
            print(
                f"ALERT #{received:02d} source={record.topic} "
                f"sensor_id={alert['sensor_id']} "
                f"temperature={float(alert['temperature']):.2f}C "
                f"humidity={float(alert['humidity']):.2f}% "
                f"time={alert['timestamp']} message={alert['message']}",
                flush=True,
            )
            consumer.commit()
            if max_alerts and received >= max_alerts:
                break
    finally:
        consumer.close()

    print(f"SUMMARY alerts_received={received}", flush=True)
    return received


if __name__ == "__main__":
    arguments = parse_args()
    run_alert_consumer(
        run_id=arguments.run_id,
        max_alerts=arguments.max_alerts,
        idle_timeout=arguments.idle_timeout,
    )

