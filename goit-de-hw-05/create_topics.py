"""Етап 1: створення та перевірка трьох персональних Kafka-топіків."""

from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

from configs import ALL_TOPICS, TOPIC_PREFIX, kafka_client_config


def create_required_topics() -> list[str]:
    admin_client = KafkaAdminClient(
        **kafka_client_config(),
        client_id=f"{TOPIC_PREFIX}_admin",
    )

    try:
        existing_topics = set(admin_client.list_topics())
        missing_topics = [
            NewTopic(name=topic, num_partitions=2, replication_factor=1)
            for topic in ALL_TOPICS
            if topic not in existing_topics
        ]

        if missing_topics:
            try:
                admin_client.create_topics(
                    new_topics=missing_topics,
                    validate_only=False,
                )
                print(f"Створено топіків: {len(missing_topics)}")
            except TopicAlreadyExistsError:
                print("Один із топіків уже створено паралельним запитом.")
        else:
            print("Усі три топіки вже існують; повторне створення не потрібне.")

        print("\nПерсональні топіки Kafka:")
        personal_topics = sorted(
            topic for topic in admin_client.list_topics() if TOPIC_PREFIX in topic
        )

        # Вираз із критерію домашнього завдання.
        [print(topic) for topic in personal_topics]

        missing_after_creation = set(ALL_TOPICS) - set(personal_topics)
        if missing_after_creation:
            raise RuntimeError(
                f"Не вдалося підтвердити створення топіків: {sorted(missing_after_creation)}"
            )
        return personal_topics
    finally:
        admin_client.close()


if __name__ == "__main__":
    create_required_topics()

