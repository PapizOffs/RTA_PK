"""
01_parse_and_print.py
=====================
Pierwszy skrypt Spark Structured Streaming.

"""

import os
import sys

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, to_timestamp
from pyspark.sql.types import (
    StructType, StructField,
    StringType, DoubleType, IntegerType,
)



KAFKA_BOOTSTRAP = os.environ.get("BOOTSTRAP_SERVERS", "broker:9092")
KAFKA_TOPIC = os.environ.get("KAFKA_TOPIC_ODDS", "ufc-odds")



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
    StructField("timestamp",    StringType()),   # parsujemy na Timestamp poniżej
])


def main():
    spark = (
        SparkSession.builder
        .appName("UFC-Lab3-ParseAndPrint")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    print(f"[spark] wersja: {spark.version}", file=sys.stderr)
    print(f"[spark] Kafka bootstrap = {KAFKA_BOOTSTRAP}", file=sys.stderr)
    print(f"[spark] topic = {KAFKA_TOPIC}", file=sys.stderr)

    kafka_raw = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "latest")   # przy demo: zaczynamy od najnowszych
        .load()
    )

    
    parsed = (
        kafka_raw
        .select(from_json(col("value").cast("string"), ODDS_SCHEMA).alias("tx"))
        .select("tx.*")
        .withColumn("event_time", to_timestamp(col("timestamp")))
    )

    query = (
        parsed.writeStream
        .format("console")
        .outputMode("append")
        .option("truncate", False)
        .option("numRows", 10)
        .start()
    )

    print("[spark] strumień wystartował. Ctrl+C aby zatrzymać.", file=sys.stderr)
    query.awaitTermination()


if __name__ == "__main__":
    main()
