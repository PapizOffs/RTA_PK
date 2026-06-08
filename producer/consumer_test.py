"""
consumer_test.py
================
"""

import argparse
import json
import os
import sys
from collections import Counter

from kafka import KafkaConsumer


def main():
    parser = argparse.ArgumentParser(description="Testowy konsument ufc-odds")
    parser.add_argument("--bootstrap",
                        default=os.environ.get("BOOTSTRAP_SERVERS", "broker:9092"))
    parser.add_argument("--topic", default="ufc-odds")
    parser.add_argument("--group-id", default="ufc-test-consumer",
                        help="Grupa konsumentów (każda grupa ma własne offsety)")
    parser.add_argument("--from-latest", action="store_true",
                        help="Zacznij od najnowszych eventów zamiast od początku")
    parser.add_argument("--summary-every", type=int, default=20,
                        help="Co ile eventów wypisać podsumowanie")
    args = parser.parse_args()

    consumer = KafkaConsumer(
        args.topic,
        bootstrap_servers=args.bootstrap,
        group_id=args.group_id,
        auto_offset_reset="latest" if args.from_latest else "earliest",
        value_deserializer=lambda x: json.loads(x.decode("utf-8")),
        key_deserializer=lambda x: x.decode("utf-8") if x else None,
    )

    print(f"[consumer] nasłuchuję topica '{args.topic}' na {args.bootstrap}",
          file=sys.stderr)
    print(f"[consumer] group_id={args.group_id}, "
          f"start={'latest' if args.from_latest else 'earliest'}",
          file=sys.stderr)

    fight_counts = Counter()         
    bookmaker_counts = Counter()      
    total = 0

    try:
        for msg in consumer:
            ev = msg.value
            total += 1
            fight_counts[ev["fight_id"]] += 1
            bookmaker_counts[ev["bookmaker"]] += 1
            print(
                f"#{total:05d} | {ev['fight_id']} | {ev['bookmaker']:10s} "
                f"| {ev['fighter_a']:22s} ({ev['odds_a']:5.2f}) "
                f"vs {ev['fighter_b']:22s} ({ev['odds_b']:5.2f}) "
                f"| vol={ev['volume']:5d}"
            )

            if total % args.summary_every == 0:
                print("\n--- PODSUMOWANIE ---", file=sys.stderr)
                print(f"  Razem eventów: {total}", file=sys.stderr)
                print(f"  Walki:      {dict(fight_counts.most_common(5))}", file=sys.stderr)
                print(f"  Bukmacherzy: {dict(bookmaker_counts)}", file=sys.stderr)
                print("--------------------\n", file=sys.stderr)
    except KeyboardInterrupt:
        print(f"\n[consumer] zatrzymano. Razem przeczytano {total} eventów.",
              file=sys.stderr)
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
