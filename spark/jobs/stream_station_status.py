"""Baseline Structured Streaming job: read Vélib' station status from Kafka and show it.

Reads the `velib.station_status` topic, parses each JSON record against an
explicit schema, and for every micro-batch prints a per-poll summary plus a
few sample rows. No cleaning, windowing or ML yet: this only checks that
Kafka -> Spark works end to end.
"""

import os

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "velib.station_status")
CHECKPOINT_DIR = os.getenv("CHECKPOINT_DIR", "/tmp/checkpoints/stream_station_status")
TRIGGER_INTERVAL = os.getenv("TRIGGER_INTERVAL", "10 seconds")

# Only the fields we use. The feed also has camelCase duplicates
# (numBikesAvailable, ...), which are ignored.
STATION_STATUS_SCHEMA = T.StructType([
    T.StructField("station_id", T.LongType()),
    T.StructField("stationCode", T.StringType()),
    T.StructField("num_bikes_available", T.IntegerType()),
    # e.g. [{"mechanical": 4}, {"ebike": 18}]
    T.StructField("num_bikes_available_types",
                  T.ArrayType(T.MapType(T.StringType(), T.IntegerType()))),
    T.StructField("num_docks_available", T.IntegerType()),
    T.StructField("is_installed", T.IntegerType()),
    T.StructField("is_renting", T.IntegerType()),
    T.StructField("is_returning", T.IntegerType()),
    T.StructField("last_reported", T.LongType()),
    T.StructField("fetched_at", T.LongType()),
    T.StructField("feed_last_updated", T.LongType()),
])


def bikes_of_type(bike_type: str):
    """Sum one bike type out of the list-of-maps format the feed uses."""
    return F.expr(
        f"aggregate(num_bikes_available_types, 0, (acc, m) -> acc + coalesce(m['{bike_type}'], 0))"
    )


def parse(raw: DataFrame) -> DataFrame:
    parsed = raw.select(
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.from_json(F.col("value").cast("string"), STATION_STATUS_SCHEMA).alias("r"),
    ).select("kafka_partition", "kafka_offset", "r.*")

    return parsed.select(
        "station_id",
        F.col("stationCode").alias("station_code"),
        F.col("num_bikes_available").alias("bikes"),
        bikes_of_type("mechanical").alias("mechanical"),
        bikes_of_type("ebike").alias("ebike"),
        F.col("num_docks_available").alias("docks"),
        "is_installed",
        "is_renting",
        "is_returning",
        F.timestamp_seconds("last_reported").alias("last_reported"),
        F.timestamp_seconds("fetched_at").alias("fetched_at"),
        "kafka_partition",
        "kafka_offset",
    )


def show_batch(batch: DataFrame, batch_id: int) -> None:
    batch.persist()
    n = batch.count()
    print(f"\n===== micro-batch {batch_id}: {n} records =====", flush=True)
    if n:
        (batch.groupBy("fetched_at")
              .agg(F.count("*").alias("stations"),
                   F.sum(F.when(F.col("bikes") == 0, 1).otherwise(0)).alias("no_bikes"),
                   F.sum(F.when(F.col("docks") == 0, 1).otherwise(0)).alias("no_docks"),
                   F.sum("bikes").alias("total_bikes"),
                   F.max("last_reported").alias("latest_station_report"))
              .orderBy("fetched_at")
              .show(truncate=False))
        batch.orderBy("station_id").show(5, truncate=False)
    batch.unpersist()


def main() -> None:
    spark = SparkSession.builder.appName("bikecast-stream-station-status").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    raw = (spark.readStream
           .format("kafka")
           .option("kafka.bootstrap.servers", BOOTSTRAP_SERVERS)
           .option("subscribe", TOPIC)
           .option("startingOffsets", "latest")
           .option("failOnDataLoss", "false")
           .load())

    query = (parse(raw).writeStream
             .foreachBatch(show_batch)
             .option("checkpointLocation", CHECKPOINT_DIR)
             .trigger(processingTime=TRIGGER_INTERVAL)
             .start())
    query.awaitTermination()


if __name__ == "__main__":
    main()
