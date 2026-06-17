import os

from pyspark.sql import SparkSession

EXPORT_BASE_DIR = os.getenv("EXPORT_BASE_DIR", "/opt/spark-data/exports")

ENRICHED_OUTPUT_PATH = f"{EXPORT_BASE_DIR}/enriched_tickets"
AGG_SNAPSHOT_PATH = f"{EXPORT_BASE_DIR}/ticket_counts_snapshot"
AGG_HISTORY_PATH = f"{EXPORT_BASE_DIR}/ticket_counts_history"

spark = (
    SparkSession.builder
    .appName("CheckParquetExports")
    .master("local[1]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


def path_exists(path: str) -> bool:
    return os.path.exists(path)


def check_enriched():
    print("\n" + "=" * 80)
    print("CHECKING ENRICHED TICKETS PARQUET")
    print("=" * 80)

    if not path_exists(ENRICHED_OUTPUT_PATH):
        print(f"Path not found: {ENRICHED_OUTPUT_PATH}")
        return

    df = spark.read.parquet(ENRICHED_OUTPUT_PATH)

    print("\nSchema:")
    df.printSchema()

    print("\nTotal rows:")
    print(df.count())

    print("\nSample rows:")
    df.show(20, truncate=False)

    print("\nCount by request_type:")
    df.groupBy("request_type").count().orderBy("request_type").show(truncate=False)

    print("\nCount by priority:")
    df.groupBy("priority").count().orderBy("priority").show(truncate=False)

    print("\nCount by support_team:")
    df.groupBy("support_team").count().orderBy("support_team").show(truncate=False)


def check_agg_snapshot():
    print("\n" + "=" * 80)
    print("CHECKING AGGREGATE SNAPSHOT PARQUET")
    print("=" * 80)

    if not path_exists(AGG_SNAPSHOT_PATH):
        print(f"Path not found: {AGG_SNAPSHOT_PATH}")
        return

    df = spark.read.parquet(AGG_SNAPSHOT_PATH)

    print("\nSchema:")
    df.printSchema()

    print("\nTotal rows:")
    print(df.count())

    print("\nSnapshot rows:")
    df.orderBy("request_type", "priority").show(50, truncate=False)


def check_agg_history():
    print("\n" + "=" * 80)
    print("CHECKING AGGREGATE HISTORY PARQUET")
    print("=" * 80)

    if not path_exists(AGG_HISTORY_PATH):
        print(f"Path not found: {AGG_HISTORY_PATH}")
        return

    df = spark.read.parquet(AGG_HISTORY_PATH)

    print("\nSchema:")
    df.printSchema()

    print("\nTotal rows:")
    print(df.count())

    print("\nLatest history rows:")
    df.orderBy(df["batch_id"].desc(), df["request_type"].asc()).show(50, truncate=False)

    print("\nNumber of rows by batch_id:")
    df.groupBy("batch_id").count().orderBy("batch_id").show(truncate=False)


if __name__ == "__main__":
    check_enriched()
    check_agg_snapshot()
    check_agg_history()
    spark.stop()