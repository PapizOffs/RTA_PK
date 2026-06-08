"""
ml_consumer.py
==============
"""

import argparse
import json
import os
import sys
import uuid
from collections import defaultdict, deque
from datetime import datetime

import requests
from kafka import KafkaConsumer, KafkaProducer


WINDOW_LOOKBACK = 5
VOLUME_LOOKBACK = 10


def compute_features(event: dict, buffer: deque) -> dict | None:

    if len(buffer) < VOLUME_LOOKBACK:
        return None

    ref = buffer[-WINDOW_LOOKBACK]
    pct_change_5 = (event["odds_a"] - ref["odds_a"]) / ref["odds_a"]
    avg_volume = sum(e["volume"] for e in buffer) / len(buffer)
    volume_ratio = event["volume"] / max(1.0, avg_volume)

    return {
        "odds_a":       event["odds_a"],
        "odds_b":       event["odds_b"],
        "pct_change_5": pct_change_5,
        "volume_ratio": volume_ratio,
    }


def main():
    parser = argparse.ArgumentParser(description="ML consumer for UFC anomalies")
    parser.add_argument("--bootstrap",
                        default=os.environ.get("BOOTSTRAP_SERVERS", "broker:9092"))
    parser.add_argument("--topic-in",  default="ufc-odds")
    parser.add_argument("--topic-out", default="ufc-alerts")
    parser.add_argument("--group-id",  default="ufc-ml-consumer")
    parser.add_argument("--api-url",   default=os.environ.get(
        "ANOMALY_API_URL", "http://localhost:8001/score"))
    parser.add_argument("--from-latest", action="store_true")
    parser.add_argument("--min-score", type=float, default=0.0,
                        help="Dodatkowy próg — alert tylko gdy anomaly_score "
                             "powyżej tej wartości (domyślnie 0 = każda anomalia)")
    args = parser.parse_args()

    consumer = KafkaConsumer(
        args.topic_in,
        bootstrap_servers=args.bootstrap,
        group_id=args.group_id,
        auto_offset_reset="latest" if args.from_latest else "earliest",
        value_deserializer=lambda x: json.loads(x.decode("utf-8")),
    )

    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap,
        value_serializer=lambda v: json.dumps(v, default=str).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8") if k else None,
    )

    print(f"[ml-consumer] subscribed: {args.topic_in} → {args.topic_out}",
          file=sys.stderr)
    print(f"[ml-consumer] API: {args.api_url}", file=sys.stderr)

    try:
        h = requests.get(args.api_url.replace("/score", "/health"), timeout=3)
        h.raise_for_status()
        print(f"[ml-consumer] API health: {h.json()}", file=sys.stderr)
    except Exception as e:
        print(f"[ml-consumer] WARNING — API niedostępne: {e}", file=sys.stderr)
        print(f"[ml-consumer] Konsument poleci dalej, ale alertów nie będzie.",
              file=sys.stderr)

    buffers: dict = defaultdict(lambda: deque(maxlen=20))

    n_seen = 0
    n_scored = 0
    n_alerts = 0

    try:
        for msg in consumer:
            event = msg.value
            n_seen += 1
            key = (event["fight_id"], event["bookmaker"])

            features = compute_features(event, buffers[key])
            buffers[key].append(event)

            if features is None:
                continue  # za mały bufor, jeszcze nie skoruj

            # Wywołaj API
            try:
                r = requests.post(args.api_url, json=features, timeout=2)
                r.raise_for_status()
                resp = r.json()
            except Exception as e:
                if n_seen % 50 == 0:
                    print(f"[ml-consumer] API error: {e}", file=sys.stderr)
                continue

            n_scored += 1

            if resp["is_anomaly"] and resp["anomaly_score"] >= args.min_score:
                alert = {
                    "alert_id":     str(uuid.uuid4()),
                    "alert_type":   "ml_anomaly",
                    "rule":         "IF",
                    "fight_id":     event["fight_id"],
                    "bookmaker":    event["bookmaker"],
                    "detected_at":  datetime.now().isoformat(),
                    "details": {
                        "anomaly_score":         resp["anomaly_score"],
                        "raw_decision_function": resp["raw_decision_function"],
                        "model":                  resp["model"],
                        "features":               features,
                        "source_event_id":        event["event_id"],
                    },
                }
                producer.send(args.topic_out, key=event["fight_id"], value=alert)
                n_alerts += 1

                if n_alerts <= 10 or n_alerts % 10 == 0:
                    print(
                        f"[ML-ALERT] {event['fight_id']} | {event['bookmaker']:10s} "
                        f"| score={resp['anomaly_score']:.3f} "
                        f"| pct_change_5={features['pct_change_5']:+.2%} "
                        f"| vol_ratio={features['volume_ratio']:.2f}",
                        file=sys.stderr,
                    )

            if n_seen % 200 == 0:
                rate = n_alerts / max(1, n_scored)
                print(f"[ml-consumer] przeczytano={n_seen} scorowano={n_scored} "
                      f"alertów={n_alerts} ({rate:.1%})", file=sys.stderr)

    except KeyboardInterrupt:
        print(f"\n[ml-consumer] zatrzymano. seen={n_seen} scored={n_scored} "
              f"alerts={n_alerts}", file=sys.stderr)
    finally:
        producer.flush()
        producer.close()
        consumer.close()


if __name__ == "__main__":
    main()
