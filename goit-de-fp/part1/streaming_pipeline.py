"""Частина 1 фінального проєкту: MySQL -> Kafka -> Spark -> Kafka + MySQL."""

import os

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType


MYSQL_HOST = os.getenv("MYSQL_HOST", "localhost")
MYSQL_PORT = os.getenv("MYSQL_PORT", "3308")
MYSQL_DATABASE = os.getenv("MYSQL_DATABASE", "olympic_dataset")
MYSQL_USER = os.getenv("MYSQL_USER", "fp_user")
MYSQL_PASSWORD = os.getenv("MYSQL_PASSWORD", "your_password")

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9094")
KAFKA_INPUT_TOPIC = os.getenv("KAFKA_INPUT_TOPIC", "athlete_event_results")
KAFKA_OUTPUT_TOPIC = os.getenv("KAFKA_OUTPUT_TOPIC", "athlete_enriched_aggregates")
CHECKPOINT_LOCATION = os.getenv(
    "CHECKPOINT_LOCATION", ".runtime/checkpoints/streaming_pipeline"
)

JDBC_URL = (
    f"jdbc:mysql://{MYSQL_HOST}:{MYSQL_PORT}/{MYSQL_DATABASE}"
    "?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=UTC"
)
JDBC_OPTIONS = {
    "url": JDBC_URL,
    "driver": "com.mysql.cj.jdbc.Driver",
    "user": MYSQL_USER,
    "password": MYSQL_PASSWORD,
}


def read_mysql_table(spark: SparkSession, table_name: str) -> DataFrame:
    """Зчитує таблицю MySQL через JDBC."""
    return (
        spark.read.format("jdbc")
        .options(**JDBC_OPTIONS, dbtable=table_name)
        .load()
    )


def write_microbatch(batch_df: DataFrame, batch_id: int) -> None:
    """Fan-out: записує один мікробатч одночасно у Kafka та MySQL."""
    if batch_df.isEmpty():
        print(f"Мікробатч {batch_id}: немає нових агрегатів.")
        return

    cached_batch = batch_df.persist()
    print(f"Мікробатч {batch_id}: фінальні агрегати")
    cached_batch.orderBy("sport", "medal", "sex", "country_noc").show(
        20, truncate=False
    )

    # Етап 6.a): запис мікробатчу у вихідний Kafka-топік.
    kafka_batch = cached_batch.select(
        F.concat_ws(
            "|", "sport", "medal", "sex", F.coalesce("country_noc", F.lit("UNKNOWN"))
        ).alias("key"),
        F.to_json(F.struct(*[F.col(column) for column in cached_batch.columns])).alias(
            "value"
        ),
    )
    (
        kafka_batch.write.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("topic", KAFKA_OUTPUT_TOPIC)
        .save()
    )

    # Етап 6.b): запис того самого мікробатчу у MySQL.
    (
        cached_batch.write.format("jdbc")
        .options(
            **JDBC_OPTIONS,
            dbtable="athlete_enriched_aggregates",
        )
        .mode("append")
        .save()
    )
    cached_batch.unpersist()


def main() -> None:
    spark = (
        SparkSession.builder.appName("GoITFinalProjectStreaming")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    # Етап 1: зчитування фізичних показників атлетів із MySQL.
    athlete_bio_raw = read_mysql_table(spark, "athlete_bio")

    # Етап 2: відкидання порожніх і нечислових height/weight та приведення типів.
    numeric_pattern = r"^[0-9]+([.][0-9]+)?$"
    athlete_bio = (
        athlete_bio_raw.filter(
            F.trim(F.col("height")).rlike(numeric_pattern)
            & F.trim(F.col("weight")).rlike(numeric_pattern)
        )
        .select(
            F.col("athlete_id").cast("long").alias("athlete_id"),
            F.col("sex"),
            F.col("country_noc"),
            F.trim(F.col("height")).cast("double").alias("height"),
            F.trim(F.col("weight")).cast("double").alias("weight"),
        )
        .filter(
            F.col("athlete_id").isNotNull()
            & (F.col("height") > 0)
            & (F.col("weight") > 0)
        )
        .dropDuplicates(["athlete_id"])
    )
    print("Етапи 1-2: очищені біологічні дані")
    athlete_bio.show(10, truncate=False)

    # Етап 3.a): зчитування результатів з MySQL і публікація JSON у Kafka.
    event_results = read_mysql_table(spark, "athlete_event_results")
    event_schema: StructType = event_results.schema
    event_json = event_results.select(
        F.col("athlete_id").cast("string").alias("key"),
        F.to_json(F.struct(*[F.col(column) for column in event_results.columns])).alias(
            "value"
        ),
    )
    (
        event_json.write.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("topic", KAFKA_INPUT_TOPIC)
        .save()
    )

    # Етап 3.b): читання Kafka-потоку та розкладання JSON на окремі колонки.
    kafka_source = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", KAFKA_INPUT_TOPIC)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
    )
    event_stream = (
        kafka_source.select(
            F.from_json(F.col("value").cast("string"), event_schema).alias("event")
        )
        .select("event.*")
        .filter(F.col("athlete_id").isNotNull())
    )

    # Етап 4: stream-static join результатів із біологічними даними за athlete_id.
    enriched_stream = event_stream.alias("event").join(
        F.broadcast(athlete_bio.alias("bio")),
        F.col("event.athlete_id") == F.col("bio.athlete_id"),
        "inner",
    ).select(
        F.col("event.sport").alias("sport"),
        F.coalesce(F.col("event.medal"), F.lit("No medal")).alias("medal"),
        F.col("bio.sex").alias("sex"),
        F.col("bio.country_noc").alias("country_noc"),
        F.col("bio.height").alias("height"),
        F.col("bio.weight").alias("weight"),
    )

    # Етап 5: середні height/weight за sport, medal, sex, country_noc + timestamp.
    aggregated_stream = (
        enriched_stream.groupBy("sport", "medal", "sex", "country_noc")
        .agg(
            F.round(F.avg("height"), 2).alias("avg_height"),
            F.round(F.avg("weight"), 2).alias("avg_weight"),
        )
        .withColumn("calculation_timestamp", F.current_timestamp())
    )

    # Етап 6: foreachBatch реалізує FanOut у Kafka та MySQL.
    query = (
        aggregated_stream.writeStream.foreachBatch(write_microbatch)
        .outputMode("update")
        .option("checkpointLocation", CHECKPOINT_LOCATION)
        .trigger(availableNow=True)
        .start()
    )
    query.awaitTermination()
    print("Streaming pipeline успішно завершив доступні мікробатчі.")
    spark.stop()


if __name__ == "__main__":
    main()
