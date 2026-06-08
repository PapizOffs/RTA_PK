"""
02_windowed_aggregations.py
===========================
Drugi skrypt Spark SSS — okna czasowe + watermark + agregacja.

"""

import os
import sys

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, to_timestamp,
    window, count, avg, stddev, first, last, sum as _sum, round as _round,
)
from pyspark.sql.types import (
    StructType, StructField,
    StringType, DoubleType, IntegerType,
)


KAFKA_BOOTSTRAP = os.environ.get("BOOTSTRAP_SERVERS", "broker:9092")
KAFKA_TOPIC = os.environ.get("KAFKA_TOPIC_ODDS", "ufc-odds")

WINDOW_SIZE = os.environ.get("WINDOW_SIZE", "30 seconds")
WATERMARK_DELAY = os.environ.get("WATERMARK_DELAY", "30 seconds")


ODDS_SCHEMA = StructType([
    StructField("event_id",     StringType()),
    StructField("fight_id",     StringType()),
    StructField("fighter_a",    StringType()),
    StructField("fighter_b",    StringType()),
    StructField("weight_class", StringType()),
    StructField("bookmaker",    StringType()),
    StructField("odds_a",       DoubleType()),
    StructField("odds_b",       DoubleType()),
    StructField("volume",       IntegerType()),
    StructField("timestamp",    StringType()),
])


def main():
    spark = (
        SparkSession.builder
        .appName("UFC-Lab4-WindowedAgg")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    print(f"[spark] {spark.version} | bootstrap={KAFKA_BOOTSTRAP} | "
          f"window={WINDOW_SIZE} | watermark={WATERMARK_DELAY}", file=sys.stderr)

    kafka_raw = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "latest")
        .load()
    )

    parsed = (
        kafka_raw
        .select(from_json(col("value").cast("string"), ODDS_SCHEMA).alias("tx"))
        .select("tx.*")
        .withColumn("event_time", to_timestamp(col("timestamp")))
    )


    windowed = (
        parsed
        .withWatermark("event_time", WATERMARK_DELAY)
        .groupBy(
            window(col("event_time"), WINDOW_SIZE),
            col("fight_id"),
            col("bookmaker"),
        )
        .agg(
            count("event_id").alias("n_events"),
            _round(avg("odds_a"), 4).alias("avg_odds_a"),
            _round(stddev("odds_a"), 4).alias("std_odds_a"),
            _round(first("odds_a"), 2).alias("first_odds_a"),
            _round(last("odds_a"),  2).alias("last_odds_a"),
            _sum("volume").alias("total_volume"),
        )

        .select(
            col("window.start").alias("window_start"),
            col("window.end").alias("window_end"),
            "fight_id", "bookmaker",
            "n_events",
            "avg_odds_a", "std_odds_a",
            "first_odds_a", "last_odds_a",
            "total_volume",
        )
    )


    query = (
        windowed.writeStream
        .format("console")
        .outputMode("append")
        .option("truncate", False)
        .option("numRows", 40)
        .start()
    )

    print("[spark] agregacje uruchomione. Pierwsze wyniki za ~60s "
          "(window 30s + watermark 30s).", file=sys.stderr)
    query.awaitTermination()


if __name__ == "__main__":
    main()
