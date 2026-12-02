"""Етап 2: імітація одного IoT-датчика та надсилання показників у Kafka."""

from __future__ import annotations

import argparse
import random
import time
import uuid

from kafka import KafkaProducer

from configs import (
    BUILDING_SENSORS_TOPIC,
    TOPIC_PREFIX,
    json_serializer,
    kafka_client_config,
    utc_timestamp,
)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Імітація одного IoT-датчика")
    parser.add_argument("--sensor-id", type=int, help="ID датчика; інакше генерується один раз")
    parser.add_argument("--count", type=int, default=10, help="Кількість повідомлень; 0 = без обмеження")
    parser.add_argument("--interval", type=float, default=2.0, help="Інтервал між повідомленнями, с")
    parser.add_argument("--seed", type=int, help="Seed для відтворюваної демонстрації")
    parser.add_argument("--run-id", default=None, help="Ідентифікатор демонстраційного запуску")
    return parser.parse_args()


def run_sensor(
    sensor_id: int | None,
    count: int,
    interval: float,
    seed: int | None,
    run_id: str | None,
) -> int:
    random_generator = random.Random(seed)
    sensor_id = sensor_id or random_generator.randint(100_000, 999_999)
    run_id = run_id or f"manual_{uuid.uuid4().hex[:10]}"

    producer = KafkaProducer(
        **kafka_client_config(),
        client_id=f"{TOPIC_PREFIX}_sensor_{sensor_id}",
        key_serializer=lambda value: str(value).encode("utf-8"),
        value_serializer=json_serializer,
        acks="all",
        retries=5,
    )

    print(
        f"START sensor_id={sensor_id} run_id={run_id} "
        f"topic={BUILDING_SENSORS_TOPIC}",
        flush=True,
    )

    sent = 0
    try:
        while count == 0 or sent < count:
            payload = {
                "sensor_id": sensor_id,
                "timestamp": utc_timestamp(),
                "temperature": round(random_generator.uniform(25, 45), 2),
                "humidity": round(random_generator.uniform(15, 85), 2),
                "run_id": run_id,
            }
            metadata = producer.send(
                BUILDING_SENSORS_TOPIC,
                key=sensor_id,
                value=payload,
            ).get(timeout=15)
            sent += 1
            print(
                f"SENT #{sent:02d} sensor_id={sensor_id} "
                f"time={payload['timestamp']} "
                f"temperature={payload['temperature']:.2f}C "
                f"humidity={payload['humidity']:.2f}% "
                f"partition={metadata.partition} offset={metadata.offset}",
                flush=True,
            )
            if count == 0 or sent < count:
                time.sleep(interval)
    finally:
        producer.flush(timeout=15)
        producer.close(timeout=15)

    print(f"DONE sensor_id={sensor_id} sent={sent}", flush=True)
    return sent


if __name__ == "__main__":
    arguments = parse_args()
    run_sensor(
        sensor_id=arguments.sensor_id,
        count=arguments.count,
        interval=arguments.interval,
        seed=arguments.seed,
        run_id=arguments.run_id,
    )

