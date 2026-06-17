import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    count,
    current_timestamp,
    from_json,
    lit,
    to_timestamp,
    when,
)
from pyspark.sql.types import (
    IntegerType,
    StringType,
    StructField,
    StructType,
)

BOOTSTRAP_SERVERS = os.getenv("BOOTSTRAP_SERVERS", "redpanda:9092")
TOPIC_NAME = os.getenv("TOPIC_NAME", "client_tickets")

EXPORT_BASE_DIR = os.getenv("EXPORT_BASE_DIR", "/opt/spark-data/exports")
CHECKPOINT_BASE_DIR = os.getenv("CHECKPOINT_BASE_DIR", "/opt/spark-data/checkpoints")

ENRICHED_OUTPUT_PATH = f"{EXPORT_BASE_DIR}/enriched_tickets"
AGG_SNAPSHOT_PATH = f"{EXPORT_BASE_DIR}/ticket_counts_snapshot"
AGG_HISTORY_PATH = f"{EXPORT_BASE_DIR}/ticket_counts_history"

CHECKPOINT_ENRICHED = f"{CHECKPOINT_BASE_DIR}/export_enriched_tickets"
CHECKPOINT_AGG = f"{CHECKPOINT_BASE_DIR}/export_ticket_counts"

schema = StructType([
    StructField("ticket_id", StringType(), True),
    StructField("client_id", IntegerType(), True),
    StructField("created_at", StringType(), True),
    StructField("request", StringType(), True),
    StructField("request_type", StringType(), True),
    StructField("priority", StringType(), True),
])

spark = (
    SparkSession.builder
    .appName("ClientTicketsStreamingExport")
    .master("local[1]")
    .config("spark.sql.shuffle.partitions", "2")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

raw_df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", BOOTSTRAP_SERVERS)
    .option("subscribe", TOPIC_NAME)
    .option("startingOffsets", "earliest")
    .option("failOnDataLoss", "false")
    .option("maxOffsetsPerTrigger", "100")
    .load()
)

tickets_json_df = raw_df.selectExpr(
    "CAST(key AS STRING) AS kafka_key",
    "CAST(value AS STRING) AS json_value",
    "topic",
    "partition",
    "offset",
    "timestamp AS kafka_timestamp"
)

tickets_df = (
    tickets_json_df
    .withColumn("data", from_json(col("json_value"), schema))
    .select(
        "kafka_key",
        "topic",
        "partition",
        "offset",
        "kafka_timestamp",
        col("data.ticket_id").alias("ticket_id"),
        col("data.client_id").alias("client_id"),
        col("data.created_at").alias("created_at"),
        col("data.request").alias("request"),
        col("data.request_type").alias("request_type"),
        col("data.priority").alias("priority"),
    )
    .withColumn("created_at_ts", to_timestamp("created_at"))
)

enriched_df = (
    tickets_df
    .withColumn(
        "support_team",
        when(col("request_type") == "technical", "Equipe Technique")
        .when(col("request_type") == "billing", "Equipe Facturation")
        .when(col("request_type") == "account", "Equipe Comptes")
        .when(col("request_type") == "delivery", "Equipe Logistique")
        .otherwise("Equipe Generale")
    )
)

agg_df = (
    enriched_df
    .groupBy("request_type", "priority", "support_team")
    .agg(count("*").alias("ticket_count"))
)


def export_aggregates(batch_df, batch_id):
    if batch_df.isEmpty():
        print(f"[batch {batch_id}] Empty batch, nothing to export.")
        return

    snapshot_df = (
        batch_df
        .withColumn("batch_id", lit(batch_id))
        .withColumn("exported_at", current_timestamp())
    )

    (
        snapshot_df.write
        .mode("overwrite")
        .format("parquet")
        .save(AGG_SNAPSHOT_PATH)
    )

    (
        snapshot_df.write
        .mode("append")
        .format("parquet")
        .save(AGG_HISTORY_PATH)
    )

    print(f"[batch {batch_id}] Aggregate parquet export done.")


query_enriched_export = (
    enriched_df.writeStream
    .format("parquet")
    .outputMode("append")
    .option("path", ENRICHED_OUTPUT_PATH)
    .option("checkpointLocation", CHECKPOINT_ENRICHED)
    .partitionBy("request_type", "priority")
    .start()
)

query_agg_export = (
    agg_df.writeStream
    .outputMode("complete")
    .option("checkpointLocation", CHECKPOINT_AGG)
    .foreachBatch(export_aggregates)
    .start()
)

print("Streaming started.")
print(f"Enriched tickets exported to: {ENRICHED_OUTPUT_PATH}")
print(f"Aggregate snapshot exported to: {AGG_SNAPSHOT_PATH}")
print(f"Aggregate history exported to: {AGG_HISTORY_PATH}")

spark.streams.awaitAnyTermination()