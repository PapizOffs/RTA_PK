"""
alerts_viewer.py
================
Konsument 'ufc-alerts' do podglądu alertów w czasie rzeczywistym.

"""

import argparse
import json
import os
import sys

from kafka import KafkaConsumer


RESET  = "\x1b[0m"
RED    = "\x1b[91m"
YELLOW = "\x1b[93m"
CYAN   = "\x1b[96m"
GRAY   = "\x1b[90m"

TYPE_COLOR = {
    "sharp_move":   RED,
    "steam_move":   YELLOW,
    "volume_spike": CYAN,
}


def format_alert(a: dict) -> str:
    color = TYPE_COLOR.get(a.get("alert_type"), "")
    type_  = a.get("alert_type", "?")
    rule   = a.get("rule", "?")
    fight  = a.get("fight_id", "?")
    bm     = a.get("bookmaker") or "ALL"
    ws     = a.get("window_start", "")
    we     = a.get("window_end", "")
    d      = a.get("details", {}) or {}

    if type_ == "sharp_move":
        extra = (f"pct={d.get('pct_change', 0):+.2%} "
                 f"({d.get('first_odds_a'):.2f}→{d.get('last_odds_a'):.2f})")
    elif type_ == "steam_move":
        extra = (f"{d.get('direction','?').upper()} "
                 f"{d.get('n_books_aligned')}/{d.get('min_books_required')} books "
                 f"avg={d.get('avg_pct_change', 0):+.2%}")
    elif type_ == "volume_spike":
        extra = f"volume={d.get('total_volume')} > {d.get('threshold')}"
    else:
        extra = json.dumps(d)

    return (f"{color}[{rule} {type_:12s}]{RESET} "
            f"{fight} | {bm:10s} | "
            f"{GRAY}{ws[11:19]}-{we[11:19]}{RESET} | {extra}")


def main():
    parser = argparse.ArgumentParser(description="Podgląd ufc-alerts")
    parser.add_argument("--bootstrap",
                        default=os.environ.get("BOOTSTRAP_SERVERS", "broker:9092"))
    parser.add_argument("--topic", default="ufc-alerts")
    parser.add_argument("--from-beginning", action="store_true")
    args = parser.parse_args()

    consumer = KafkaConsumer(
        args.topic,
        bootstrap_servers=args.bootstrap,
        group_id="ufc-alerts-viewer",
        auto_offset_reset="earliest" if args.from_beginning else "latest",
        value_deserializer=lambda x: json.loads(x.decode("utf-8")),
    )

    print(f"[viewer] nasłuchuję '{args.topic}' na {args.bootstrap}", file=sys.stderr)
    total = 0
    by_type = {}
    try:
        for msg in consumer:
            a = msg.value
            total += 1
            by_type[a.get("alert_type", "?")] = by_type.get(a.get("alert_type", "?"), 0) + 1
            print(format_alert(a))
            if total % 20 == 0:
                print(f"{GRAY}— razem {total} alertów: {by_type} —{RESET}",
                      file=sys.stderr)
    except KeyboardInterrupt:
        print(f"\n[viewer] zatrzymano. Razem alertów: {total} | {by_type}",
              file=sys.stderr)
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
