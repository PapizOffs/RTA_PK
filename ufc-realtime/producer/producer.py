"""
producer.py
===========
Główny punkt wejścia producenta kursów UFC.

"""

import argparse
import json
import os
import random
import sys
import time
from datetime import datetime

from fight_card import FIGHT_CARD, BOOKMAKERS
from odds_simulator import build_books
from anomaly_injector import AnomalyInjector



def make_event(book, tick_id: int) -> dict:

    snap = book.snapshot()
    return {
        "event_id":     f"ufc-320-tick-{tick_id:06d}",
        "fight_id":     book.fight["fight_id"],
        "fighter_a":    book.fight["fighter_a"],
        "fighter_b":    book.fight["fighter_b"],
        "weight_class": book.fight["weight_class"],
        "bookmaker":    book.bookmaker["name"],
        "odds_a":       snap["odds_a"],
        "odds_b":       snap["odds_b"],
        "volume":       snap["volume"],
        "timestamp":    datetime.now().isoformat(),
    }


def make_kafka_producer(bootstrap: str):
    from kafka import KafkaProducer
    return KafkaProducer(
        bootstrap_servers=bootstrap,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        # key_serializer pozwoli partycjonować po fight_id w przyszłości
        key_serializer=lambda k: k.encode("utf-8") if k else None,
    )


def run(args):
    rng = random.Random(args.seed)

    books = build_books(FIGHT_CARD, BOOKMAKERS, rng)
    injector = AnomalyInjector(
        books, rng,
        sharp_prob=args.sharp_prob,
        steam_prob=args.steam_prob,
        volume_prob=args.volume_prob,
    )
    book_keys = list(books.keys())

    kafka_producer = None
    if args.mode == "kafka":
        try:
            kafka_producer = make_kafka_producer(args.bootstrap)
            print(f"[producer] Kafka mode: bootstrap={args.bootstrap}, topic={args.topic}",
                  file=sys.stderr)
        except Exception as e:
            print(f"[producer] BŁĄD podłączenia do Kafki: {e}", file=sys.stderr)
            sys.exit(1)
    else:
        print(f"[producer] Stdout mode (Kafka wyłączona)", file=sys.stderr)

    gt_file = None
    if args.ground_truth_file:
        gt_file = open(args.ground_truth_file, "a", encoding="utf-8")
        print(f"[producer] Ground truth → {args.ground_truth_file}", file=sys.stderr)

    print(
        f"[producer] {len(FIGHT_CARD)} walk × {len(BOOKMAKERS)} bukmacherów "
        f"= {len(books)} książek. "
        f"{args.events_per_tick} event(ów)/sekundę.",
        file=sys.stderr,
    )

    tick_id = 0
    try:
        while True:
            injected = injector.maybe_inject()
            for inj in injected:
                print(f"[INJECT] {inj}", file=sys.stderr)
                if gt_file:
                    gt_file.write(json.dumps(inj) + "\n")
                    gt_file.flush()

            for book in books.values():
                book.advance()

            for _ in range(args.events_per_tick):
                key = rng.choice(book_keys)
                event = make_event(books[key], tick_id)
                tick_id += 1

                if kafka_producer:
                    kafka_producer.send(
                        args.topic,
                        key=event["fight_id"],   # partycjonowanie po fight_id
                        value=event,
                    )
                else:
                    print(json.dumps(event, ensure_ascii=False))

            time.sleep(args.tick_seconds)
    except KeyboardInterrupt:
        print(f"\n[producer] Zatrzymano. Wyemitowano {tick_id} eventów.",
              file=sys.stderr)
    finally:
        if kafka_producer:
            kafka_producer.flush()
            kafka_producer.close()
        if gt_file:
            gt_file.close()



def parse_args():
    p = argparse.ArgumentParser(description="Producent kursów UFC dla Kafki")
    p.add_argument("--mode", choices=["stdout", "kafka"], default="stdout",
                   help="Gdzie wysyłać eventy: stdout=print, kafka=topic")
    p.add_argument("--bootstrap",
                   default=os.environ.get("BOOTSTRAP_SERVERS", "broker:9092"),
                   help="Kafka bootstrap.servers (np. broker:9092 z JupyterLab, "
                        "localhost:9092 z hosta)")
    p.add_argument("--topic", default="ufc-odds",
                   help="Nazwa topica Kafki")
    p.add_argument("--tick-seconds", type=float, default=1.0,
                   help="Długość jednego globalnego ticka")
    p.add_argument("--events-per-tick", type=int, default=4,
                   help="Ile eventów emitować w jednym ticku (40 książek, "
                        "więc 4/sek daje średnio 1 emisję per książka co 10s)")
    p.add_argument("--sharp-prob", type=float, default=0.005,
                   help="P-stwo wstrzyknięcia sharp move per tick")
    p.add_argument("--steam-prob", type=float, default=0.003,
                   help="P-stwo wstrzyknięcia steam move per tick")
    p.add_argument("--volume-prob", type=float, default=0.005,
                   help="P-stwo wstrzyknięcia volume spike per tick")
    p.add_argument("--seed", type=int, default=42,
                   help="Seed RNG dla powtarzalności")
    p.add_argument("--ground-truth-file", default=None,
                   help="Opcjonalny plik JSONL do zapisu wstrzykiwanych anomalii")
    return p.parse_args()


if __name__ == "__main__":
    run(parse_args())
