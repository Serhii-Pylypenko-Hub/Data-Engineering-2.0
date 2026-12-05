"""Етап 2 batch Data Lake: bronze -> cleaned/deduplicated silver."""

import argparse
import re
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType


TABLES = ("athlete_bio", "athlete_event_results")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--lakehouse-root", default=".runtime/lakehouse")
    return parser.parse_args()


def clean_text(text: str | None) -> str | None:
    """Залишає у тексті символи, дозволені умовою завдання."""
    if text is None:
        return None
    return re.sub(r"[^a-zA-Z0-9,.\\\"']", "", str(text))


clean_text_udf = F.udf(clean_text, StringType())


def main() -> None:
    args = parse_args()
    lakehouse_root = Path(args.lakehouse_root).resolve()
    spark = SparkSession.builder.appName("FP_Bronze_To_Silver").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    for table_name in TABLES:
        bronze_path = lakehouse_root / "bronze" / table_name
        silver_path = lakehouse_root / "silver" / table_name
        silver_df = spark.read.parquet(str(bronze_path))

        string_columns = [
            field.name for field in silver_df.schema.fields if isinstance(field.dataType, StringType)
        ]
        for column_name in string_columns:
            silver_df = silver_df.withColumn(
                column_name, clean_text_udf(F.col(column_name))
            )

        silver_df = silver_df.dropDuplicates()
        silver_df.write.mode("overwrite").parquet(str(silver_path))

        print(f"SILVER: {table_name} -> {silver_path}")
        silver_df.show(10, truncate=False)

    spark.stop()


if __name__ == "__main__":
    main()
