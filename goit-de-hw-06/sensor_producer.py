"""Генератор одного потоку IoT-сенсора для ДЗ №6.

Скрипт запускається двічі паралельно з Jupyter Notebook, щоб показати
одночасну роботу двох незалежних сенсорів.
"""

from __future__ import annotations

import argparse
import json
import random
import time
import warnings
from datetime import datetime, timedelta

from kafka import KafkaProducer


warnings.filterwarnings(
    "ignore",
    message=".*does not implement kafka.serializer.*",
    category=DeprecationWarning,
)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Генератор показників IoT-сенсора")
    parser.add_argument("--bootstrap-servers", default="127.0.0.1:9092")
    parser.add_argument("--topic", required=True)
    parser.add_argument("--sensor-id", type=int, required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--profile", choices=("hot_dry", "cold_wet"), required=True)
    parser.add_argument("--base-time", required=True, help="ISO-час першої події")
    parser.add_argument("--count", type=int, default=8)
    parser.add_argument("--interval", type=float, default=0.15)
    parser.add_argument("--event-step-seconds", type=int, default=15)
    parser.add_argument("--seed", type=int, required=True)
    return parser.parse_args()


def json_serializer(value: dict) -> bytes:
    return json.dumps(value, ensure_ascii=False).encode("utf-8")


def profile_values(profile: str, random_generator: random.Random) -> tuple[float, float]:
    """Повертає реалістичні, але детерміновані показники для демонстрації алертів."""
    if profile == "hot_dry":
        temperature = 44.0 + random_generator.uniform(-1.0, 1.0)
        humidity = 30.0 + random_generator.uniform(-3.0, 3.0)
    else:
        temperature = 24.0 + random_generator.uniform(-1.0, 1.0)
        humidity = 72.0 + random_generator.uniform(-3.0, 3.0)
    return round(temperature, 2), round(humidity, 2)


def main() -> None:
    args = parse_args()
    random_generator = random.Random(args.seed)
    base_time = datetime.fromisoformat(args.base_time)

    producer = KafkaProducer(
        bootstrap_servers=[item.strip() for item in args.bootstrap_servers.split(",")],
        key_serializer=lambda value: str(value).encode("utf-8"),
        value_serializer=json_serializer,
        acks="all",
        retries=5,
        client_id=f"hw06_sensor_{args.sensor_id}",
    )

    print(
        f"START sensor={args.sensor_id} profile={args.profile} "
        f"topic={args.topic} run_id={args.run_id}",
        flush=True,
    )

    try:
        for index in range(args.count):
            event_time = base_time + timedelta(seconds=index * args.event_step_seconds)
            temperature, humidity = profile_values(args.profile, random_generator)
            payload = {
                "id": args.sensor_id,
                "temperature": temperature,
                "humidity": humidity,
                "timestamp": event_time.isoformat(),
                "run_id": args.run_id,
            }
            metadata = producer.send(
                args.topic,
                key=args.sensor_id,
                value=payload,
            ).get(timeout=15)
            print(
                f"SENT #{index + 1:02d} id={args.sensor_id} "
                f"temperature={temperature:05.2f}C humidity={humidity:05.2f}% "
                f"event_time={payload['timestamp']} partition={metadata.partition} "
                f"offset={metadata.offset}",
                flush=True,
            )
            if index + 1 < args.count:
                time.sleep(args.interval)
    finally:
        producer.flush(timeout=15)
        producer.close(timeout=15)

    print(f"DONE sensor={args.sensor_id} sent={args.count}", flush=True)


if __name__ == "__main__":
    main()
