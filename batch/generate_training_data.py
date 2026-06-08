"""
generate_training_data.py
=========================
Generuje dataset treningowy dla Isolation Forest.

CECHY (FEATURES) — 4 sztuki
---------------------------
1. odds_a          : aktualny kurs zawodnika A
2. odds_b          : aktualny kurs zawodnika B
3. pct_change_5    : % zmiana odds_a vs 5 eventów temu (per fight+bookmaker)
4. volume_ratio    : volume / średnia z ostatnich 10 eventów (per fight+bookmaker)

"""

import argparse
import csv
import os
import random
import sys
from collections import defaultdict, deque

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "producer"))
from fight_card import FIGHT_CARD, BOOKMAKERS
from odds_simulator import build_books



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

def generate(n_events: int, seed: int, out_path: str):
    rng = random.Random(seed)
    books = build_books(FIGHT_CARD, BOOKMAKERS, rng)
    book_keys = list(books.keys())

    buffers = defaultdict(lambda: deque(maxlen=20))

    n_written = 0
    n_skipped = 0

    with open(out_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(
            f,
            fieldnames=["odds_a", "odds_b", "pct_change_5", "volume_ratio"],
        )
        writer.writeheader()

        for i in range(n_events):
            for book in books.values():
                book.advance()

            key = rng.choice(book_keys)
            book = books[key]
            snap = book.snapshot()

            event = {
                "fight_id":  book.fight["fight_id"],
                "bookmaker": book.bookmaker["name"],
                "odds_a":    snap["odds_a"],
                "odds_b":    snap["odds_b"],
                "volume":    snap["volume"],
            }

            features = compute_features(event, buffers[key])
            if features is not None:
                writer.writerow(features)
                n_written += 1
            else:
                n_skipped += 1

            buffers[key].append(event)

            if (i + 1) % 1000 == 0:
                print(f"  ...{i + 1}/{n_events} wygenerowanych "
                      f"(wpisanych: {n_written}, pominiętych: {n_skipped})",
                      file=sys.stderr)

    print(f"[generator] Gotowe. Zapisano {n_written} próbek do {out_path}",
          file=sys.stderr)
    print(f"[generator] Pominięto {n_skipped} eventów (za mały bufor "
          f"na początku symulacji per książka).", file=sys.stderr)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--n-events", type=int, default=10_000,
                   help="Ile eventów wygenerować łącznie")
    p.add_argument("--seed", type=int, default=2026,
                   help="Seed RNG (DIFFERENT than producer.py żeby nie nakładać scenariuszy)")
    p.add_argument("--out", default="training_data.csv",
                   help="Ścieżka do pliku wyjściowego")
    args = p.parse_args()

    print(f"[generator] generuję {args.n_events} eventów (seed={args.seed})...",
          file=sys.stderr)
    generate(args.n_events, args.seed, args.out)


if __name__ == "__main__":
    main()
