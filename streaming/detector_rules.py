"""
detector_rules.py
=================
Detektor anomalii regułowy — Spark Structured Streaming.

REGUŁY
------
R1 — SHARP MOVE
    Per (fight_id, bookmaker), w oknie 30s: jeśli procentowa zmiana
    kursu A pomiędzy pierwszym a ostatnim eventem w oknie przekracza
    SHARP_THRESHOLD (domyślnie 5%) — alert. To łapie przypadki gdy
    pojedynczy bukmacher gwałtownie ruszy kurs.

R2 — STEAM MOVE
    Per fight_id, w oknie 30s: jeśli >= STEAM_MIN_BOOKS bukmacherów
    (domyślnie 3 z 4) ruszyło kurs w TYM SAMYM kierunku o co najmniej
    STEAM_PER_BOOK_THRESHOLD (domyślnie 3%) — alert. To najmocniejszy
    sygnał — wszyscy się ustawiają na tę samą stronę.

R3 — VOLUME SPIKE
    Per (fight_id, bookmaker), w oknie 30s: jeśli sumaryczny volume
    przekracza VOLUME_THRESHOLD (domyślnie 5000) — alert. Łapie napływ
    dużych pieniędzy na jeden zakład.

"""

import json
import os
import sys
import uuid
from datetime import datetime

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, to_timestamp,
    window, count, first, last, stddev, sum as _sum, round as _round,
)
from pyspark.sql.types import (
    StructType, StructField,
    StringType, DoubleType, IntegerType,
)


KAFKA_BOOTSTRAP = os.environ.get("BOOTSTRAP_SERVERS", "broker:9092")
KAFKA_TOPIC_IN  = os.environ.get("KAFKA_TOPIC_ODDS",  "ufc-odds")
KAFKA_TOPIC_OUT = os.environ.get("KAFKA_TOPIC_ALERTS", "ufc-alerts")

WINDOW_SIZE     = os.environ.get("WINDOW_SIZE",     "30 seconds")
WATERMARK_DELAY = os.environ.get("WATERMARK_DELAY", "30 seconds")

# Progi reguł
SHARP_THRESHOLD        = float(os.environ.get("SHARP_THRESHOLD",        "0.05"))
STEAM_PER_BOOK_THRESHOLD = float(os.environ.get("STEAM_PER_BOOK_THRESHOLD", "0.03"))
STEAM_MIN_BOOKS        = int(os.environ.get("STEAM_MIN_BOOKS",          "3"))
VOLUME_THRESHOLD       = float(os.environ.get("VOLUME_THRESHOLD",       "5000"))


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


_alert_producer = None


def get_alert_producer():
    global _alert_producer
    if _alert_producer is None:
        from kafka import KafkaProducer
        _alert_producer = KafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP,
            value_serializer=lambda v: json.dumps(v, default=str).encode("utf-8"),
            key_serializer=lambda k: k.encode("utf-8") if k else None,
        )
    return _alert_producer


def emit_alert(alert: dict) -> None:
    producer = get_alert_producer()
    producer.send(KAFKA_TOPIC_OUT, key=alert.get("fight_id"), value=alert)


def detect_in_batch(pdf, batch_id: int) -> list[dict]:
    """
    Otrzymuje pandas DataFrame z kolumnami:
      window_start, window_end, fight_id, bookmaker,
      n_events, avg_odds_a, std_odds_a,
      first_odds_a, last_odds_a, total_volume
    Zwraca listę alertów (dict).
    """
    alerts = []

    safe_first = pdf["first_odds_a"].replace(0, float("nan"))
    pdf = pdf.assign(
        pct_change=(pdf["last_odds_a"] - pdf["first_odds_a"]) / safe_first
    ).fillna({"pct_change": 0.0})

    now_iso = datetime.now().isoformat()


    sharp_mask = pdf["pct_change"].abs() > SHARP_THRESHOLD
    for _, row in pdf[sharp_mask].iterrows():
        alerts.append({
            "alert_id":     str(uuid.uuid4()),
            "alert_type":   "sharp_move",
            "rule":         "R1",
            "fight_id":     row["fight_id"],
            "bookmaker":    row["bookmaker"],
            "window_start": row["window_start"].isoformat(),
            "window_end":   row["window_end"].isoformat(),
            "details": {
                "first_odds_a":  float(row["first_odds_a"]),
                "last_odds_a":   float(row["last_odds_a"]),
                "pct_change":    round(float(row["pct_change"]), 4),
                "threshold":     SHARP_THRESHOLD,
                "n_events":      int(row["n_events"]),
            },
            "detected_at":  now_iso,
            "batch_id":     int(batch_id),
        })


    def classify(p):
        if p >  STEAM_PER_BOOK_THRESHOLD: return "up"
        if p < -STEAM_PER_BOOK_THRESHOLD: return "down"
        return "flat"

    directional = pdf.assign(direction=pdf["pct_change"].apply(classify))
    directional = directional[directional["direction"] != "flat"]

    if not directional.empty:
        grouped = (
            directional
            .groupby(["window_start", "window_end", "fight_id", "direction"])
            .agg(
                n_books=("bookmaker", "nunique"),
                avg_pct=("pct_change", "mean"),
                books=("bookmaker", lambda x: sorted(set(x))),
            )
            .reset_index()
        )
        steam = grouped[grouped["n_books"] >= STEAM_MIN_BOOKS]
        for _, row in steam.iterrows():
            alerts.append({
                "alert_id":     str(uuid.uuid4()),
                "alert_type":   "steam_move",
                "rule":         "R2",
                "fight_id":     row["fight_id"],
                "bookmaker":    None,  # steam dotyczy wielu booków
                "window_start": row["window_start"].isoformat(),
                "window_end":   row["window_end"].isoformat(),
                "details": {
                    "direction":             row["direction"],
                    "n_books_aligned":       int(row["n_books"]),
                    "min_books_required":    STEAM_MIN_BOOKS,
                    "avg_pct_change":        round(float(row["avg_pct"]), 4),
                    "affected_bookmakers":   list(row["books"]),
                    "per_book_threshold":    STEAM_PER_BOOK_THRESHOLD,
                },
                "detected_at":  now_iso,
                "batch_id":     int(batch_id),
            })


    volume_mask = pdf["total_volume"] > VOLUME_THRESHOLD
    for _, row in pdf[volume_mask].iterrows():
        alerts.append({
            "alert_id":     str(uuid.uuid4()),
            "alert_type":   "volume_spike",
            "rule":         "R3",
            "fight_id":     row["fight_id"],
            "bookmaker":    row["bookmaker"],
            "window_start": row["window_start"].isoformat(),
            "window_end":   row["window_end"].isoformat(),
            "details": {
                "total_volume": int(row["total_volume"]),
                "threshold":    VOLUME_THRESHOLD,
                "n_events":     int(row["n_events"]),
            },
            "detected_at":  now_iso,
            "batch_id":     int(batch_id),
        })

    return alerts



def process_batch(batch_df, batch_id):
    """
    batch_df: Spark DataFrame z zakończonymi oknami agregacji
    """
    if batch_df.rdd.isEmpty():
        return

    pdf = batch_df.toPandas()
    if pdf.empty:
        return

    alerts = detect_in_batch(pdf, batch_id)

    if not alerts:
        print(f"[batch {batch_id}] {len(pdf)} okien, 0 alertów", file=sys.stderr)
        return

    for alert in alerts:
        emit_alert(alert)
    get_alert_producer().flush()

    by_type = {}
    for a in alerts:
        by_type[a["alert_type"]] = by_type.get(a["alert_type"], 0) + 1
    print(f"[batch {batch_id}] {len(pdf)} okien → {len(alerts)} alertów: {by_type}",
          file=sys.stderr)


def main():
    spark = (
        SparkSession.builder
        .appName("UFC-DetectorRules")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    print(
        f"[spark] {spark.version} | bootstrap={KAFKA_BOOTSTRAP} | "
        f"in={KAFKA_TOPIC_IN} out={KAFKA_TOPIC_OUT}",
        file=sys.stderr,
    )
    print(
        f"[rules] R1 sharp>{SHARP_THRESHOLD} | "
        f"R2 steam>=({STEAM_MIN_BOOKS} books × {STEAM_PER_BOOK_THRESHOLD}) | "
        f"R3 volume>{VOLUME_THRESHOLD}",
        file=sys.stderr,
    )

    raw = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", KAFKA_TOPIC_IN)
        .option("startingOffsets", "latest")
        .load()
    )
    parsed = (
        raw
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
            _round(first("odds_a"), 4).alias("first_odds_a"),
            _round(last("odds_a"),  4).alias("last_odds_a"),
            _round(stddev("odds_a"), 4).alias("std_odds_a"),
            _sum("volume").alias("total_volume"),
            _round(
                (last("odds_a") + first("odds_a")) / 2.0, 4
            ).alias("avg_odds_a"),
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
        .outputMode("append")
        .foreachBatch(process_batch)
        .option(
            "checkpointLocation",
            os.environ.get("CHECKPOINT_DIR", "/tmp/ufc_detector_rules_ckpt"),
        )
        .start()
    )

    print("[spark] detektor uruchomiony. Pierwsze okna zamkną się "
          "za ~60s (window 30s + watermark 30s).", file=sys.stderr)
    query.awaitTermination()


if __name__ == "__main__":
    main()
