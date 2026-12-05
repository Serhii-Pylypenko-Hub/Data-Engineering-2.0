"""Етап 3 batch Data Lake: silver tables -> gold/avg_stats."""

import argparse
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--lakehouse-root", default=".runtime/lakehouse")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    lakehouse_root = Path(args.lakehouse_root).resolve()
    spark = SparkSession.builder.appName("FP_Silver_To_Gold").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    athlete_bio = spark.read.parquet(
        str(lakehouse_root / "silver" / "athlete_bio")
    )
    event_results = spark.read.parquet(
        str(lakehouse_root / "silver" / "athlete_event_results")
    )

    joined_df = event_results.alias("event").join(
        athlete_bio.alias("bio"),
        F.col("event.athlete_id") == F.col("bio.athlete_id"),
        "inner",
    ).select(
        F.col("event.sport").alias("sport"),
        F.coalesce(F.col("event.medal"), F.lit("No medal")).alias("medal"),
        F.col("bio.sex").alias("sex"),
        F.col("bio.country_noc").alias("country_noc"),
        F.col("bio.weight").cast("double").alias("weight"),
        F.col("bio.height").cast("double").alias("height"),
    )

    gold_df = (
        joined_df.filter(
            F.col("weight").isNotNull()
            & F.col("height").isNotNull()
            & (F.col("weight") > 0)
            & (F.col("height") > 0)
        )
        .groupBy("sport", "medal", "sex", "country_noc")
        .agg(
            F.round(F.avg("weight"), 2).alias("avg_weight"),
            F.round(F.avg("height"), 2).alias("avg_height"),
        )
        .withColumn("calculation_timestamp", F.current_timestamp())
        .orderBy("sport", "medal", "sex", "country_noc")
    )

    output_path = lakehouse_root / "gold" / "avg_stats"
    gold_df.write.mode("overwrite").parquet(str(output_path))

    print(f"GOLD: avg_stats -> {output_path}")
    gold_df.show(20, truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()
