"""Етапи 3–4: фільтрація показників і надсилання Kafka-сповіщень."""

from __future__ import annotations

import argparse
import re

from kafka import KafkaConsumer, KafkaProducer

from configs import (
    BUILDING_SENSORS_TOPIC,
    HUMIDITY_ALERTS_TOPIC,
    TOPIC_PREFIX,
    TEMPERATURE_ALERTS_TOPIC,
    json_deserializer,
    json_serializer,
    kafka_client_config,
    utc_timestamp,
)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Обробка даних IoT-датчиків")
    parser.add_argument("--run-id", help="Обробляти лише повідомлення цього запуску")
    parser.add_argument("--max-messages", type=int, default=0, help="0 = працювати без обмеження")
    parser.add_argument("--idle-timeout", type=int, default=30, help="Час очікування повідомлень, с")
    return parser.parse_args()


def _safe_group_suffix(value: str | None) -> str:
    return re.sub(r"[^a-zA-Z0-9_.-]", "_", value or "default")


def run_processor(run_id: str | None, max_messages: int, idle_timeout: int) -> tuple[int, int, int]:
    consumer = KafkaConsumer(
        BUILDING_SENSORS_TOPIC,
        **kafka_client_config(),
        client_id=f"{TOPIC_PREFIX}_alert_processor",
        group_id=f"{TOPIC_PREFIX}_processor_{_safe_group_suffix(run_id)}",
        auto_offset_reset="latest",
        enable_auto_commit=False,
        key_deserializer=lambda value: value.decode("utf-8") if value else None,
        value_deserializer=json_deserializer,
        consumer_timeout_ms=idle_timeout * 1000,
    )
    producer = KafkaProducer(
        **kafka_client_config(),
        client_id=f"{TOPIC_PREFIX}_alert_producer",
        key_serializer=lambda value: str(value).encode("utf-8"),
        value_serializer=json_serializer,
        acks="all",
        retries=5,
    )

    processed = 0
    temperature_alerts = 0
    humidity_alerts = 0

    print(
        f"PROCESSOR START topic={BUILDING_SENSORS_TOPIC} run_id={run_id or 'ALL'}",
        flush=True,
    )

    try:
        for record in consumer:
            data = record.value
            if run_id and data.get("run_id") != run_id:
                continue

            processed += 1
            sensor_id = data["sensor_id"]
            temperature = float(data["temperature"])
            humidity = float(data["humidity"])
            print(
                f"RECEIVED #{processed:02d} sensor_id={sensor_id} "
                f"temperature={temperature:.2f}C humidity={humidity:.2f}% "
                f"partition={record.partition} offset={record.offset}",
                flush=True,
            )

            if temperature > 40:
                alert = {
                    **data,
                    "alert_type": "temperature",
                    "alert_timestamp": utc_timestamp(),
                    "message": f"Температура {temperature:.2f}°C перевищує допустимі 40°C",
                }
                print(
                    f"FILTERED TEMPERATURE sensor_id={sensor_id} value={temperature:.2f}C",
                    flush=True,
                )
                metadata = producer.send(
                    TEMPERATURE_ALERTS_TOPIC,
                    key=sensor_id,
                    value=alert,
                ).get(timeout=15)
                temperature_alerts += 1
                print(
                    f"SENT -> {TEMPERATURE_ALERTS_TOPIC} "
                    f"partition={metadata.partition} offset={metadata.offset}",
                    flush=True,
                )

            if humidity > 80 or humidity < 20:
                condition = "перевищує 80%" if humidity > 80 else "нижча за 20%"
                alert = {
                    **data,
                    "alert_type": "humidity",
                    "alert_timestamp": utc_timestamp(),
                    "message": f"Вологість {humidity:.2f}% {condition}",
                }
                print(
                    f"FILTERED HUMIDITY sensor_id={sensor_id} value={humidity:.2f}%",
                    flush=True,
                )
                metadata = producer.send(
                    HUMIDITY_ALERTS_TOPIC,
                    key=sensor_id,
                    value=alert,
                ).get(timeout=15)
                humidity_alerts += 1
                print(
                    f"SENT -> {HUMIDITY_ALERTS_TOPIC} "
                    f"partition={metadata.partition} offset={metadata.offset}",
                    flush=True,
                )

            consumer.commit()
            if max_messages and processed >= max_messages:
                break
    finally:
        producer.flush(timeout=15)
        producer.close(timeout=15)
        consumer.close()

    print(
        f"SUMMARY processed={processed} temperature_alerts={temperature_alerts} "
        f"humidity_alerts={humidity_alerts}",
        flush=True,
    )
    return processed, temperature_alerts, humidity_alerts


if __name__ == "__main__":
    arguments = parse_args()
    run_processor(
        run_id=arguments.run_id,
        max_messages=arguments.max_messages,
        idle_timeout=arguments.idle_timeout,
    )

