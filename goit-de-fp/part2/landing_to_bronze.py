"""Етап 1 batch Data Lake: landing CSV -> bronze Parquet."""

import argparse
from pathlib import Path
from urllib.request import urlretrieve

from pyspark.sql import SparkSession


TABLES = ("athlete_bio", "athlete_event_results")
BASE_URL = "https://ftp.goit.study/neoversity"


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--source-dir", default=".runtime/data")
    parser.add_argument("--lakehouse-root", default=".runtime/lakehouse")
    return parser.parse_args()


def download_data(table_name: str, source_dir: Path) -> Path:
    """Завантажує оригінальний CSV, якщо локального файла ще немає."""
    source_dir.mkdir(parents=True, exist_ok=True)
    csv_path = source_dir / f"{table_name}.csv"
    if not csv_path.exists():
        url = f"{BASE_URL}/{table_name}.csv"
        print(f"Завантаження {url} -> {csv_path}")
        urlretrieve(url, csv_path)
    else:
        print(f"Використовується вже завантажений файл: {csv_path}")
    return csv_path


def main() -> None:
    args = parse_args()
    source_dir = Path(args.source_dir).resolve()
    lakehouse_root = Path(args.lakehouse_root).resolve()

    spark = SparkSession.builder.appName("FP_Landing_To_Bronze").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    for table_name in TABLES:
        csv_path = download_data(table_name, source_dir)
        bronze_df = (
            spark.read.option("header", True)
            .option("inferSchema", True)
            .option("multiLine", True)
            .option("escape", '"')
            .csv(str(csv_path))
        )
        output_path = lakehouse_root / "bronze" / table_name
        bronze_df.write.mode("overwrite").parquet(str(output_path))

        print(f"BRONZE: {table_name} -> {output_path}")
        bronze_df.show(10, truncate=False)

    spark.stop()


if __name__ == "__main__":
    main()
