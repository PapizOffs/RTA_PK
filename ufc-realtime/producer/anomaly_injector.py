"""
anomaly_injector.py
===================
Losowo wstrzykuje "anomalie" do strumienia kursów.
TRZY TYPY ANOMALII
------------------
1. **Sharp move** (R1)
   Jeden bukmacher gwałtownie zmienia kurs jednej walki (np. +15% w
   prawdopodobieństwie w ciągu 3 sekund). Symuluje sytuację, gdy
   duży gracz obstawia po jednej stronie i bukmacher przesuwa linię
   żeby zniechęcić dalszych chętnych.

2. **Steam move** (R2)
   Wszyscy bukmacherzy przesuwają kurs danej walki w tym samym kierunku,
   w krótkim czasie. To najmocniejszy sygnał — oznacza "ostre pieniądze"
   (informowani gracze) wchodzące jednocześnie na rynek.

3. **Volume spike** (R3)
   Konkretna para (walka, bukmacher) dostaje 10x większy volume
   przez ~30 sekund — duże pieniądze leją się na jeden zakład.

"""

import random
from datetime import datetime


class AnomalyInjector:

    def __init__(
        self,
        books: dict,
        rng: random.Random,
        sharp_prob: float = 0.005,
        steam_prob: float = 0.003,
        volume_prob: float = 0.005,
    ):
        self.books = books
        self.rng = rng

        self.sharp_prob = sharp_prob
        self.steam_prob = steam_prob
        self.volume_prob = volume_prob

        self._all_keys = list(books.keys())
        self._fight_ids = sorted({k[0] for k in self._all_keys})


    def maybe_inject(self) -> list[dict]:
        events = []
        if self.rng.random() < self.sharp_prob:
            events.append(self._inject_sharp_move())
        if self.rng.random() < self.steam_prob:
            events.append(self._inject_steam_move())
        if self.rng.random() < self.volume_prob:
            events.append(self._inject_volume_spike())
        return events

    # ---------------------------------------------------------------------
    # R1: Sharp move — jeden bukmacher, jedna walka, duży skok kursu
    # ---------------------------------------------------------------------
    def _inject_sharp_move(self) -> dict:
        key = self.rng.choice(self._all_keys)
        fight_id, bookmaker = key

        direction = self.rng.choice([-1, 1])  # w którą stronę przesunąć p_a
        magnitude = self.rng.uniform(0.12, 0.20)  # 12-20% przesunięcie probability
        delta = direction * magnitude

        # Rozłóż szok na 3 sekundy — bardziej realistyczne niż pojedynczy skok
        self.books[key].inject_shock(total_delta=delta, n_ticks=3)

        return {
            "anomaly_type": "sharp_move",
            "fight_id":     fight_id,
            "bookmaker":    bookmaker,
            "delta_p_a":    round(delta, 4),
            "timestamp":    datetime.now().isoformat(),
        }

    # ---------------------------------------------------------------------
    # R2: Steam move — wszystkie booki dla danej walki, ten sam kierunek
    # ---------------------------------------------------------------------
    def _inject_steam_move(self) -> dict:
        fight_id = self.rng.choice(self._fight_ids)
        direction = self.rng.choice([-1, 1])
        magnitude = self.rng.uniform(0.06, 0.10)  # umiarkowane, ale u wszystkich
        delta = direction * magnitude

        affected = []
        for (fid, bm), book in self.books.items():
            if fid == fight_id:
                book.inject_shock(total_delta=delta, n_ticks=5)
                affected.append(bm)

        return {
            "anomaly_type": "steam_move",
            "fight_id":     fight_id,
            "delta_p_a":    round(delta, 4),
            "affected_bookmakers": affected,
            "timestamp":    datetime.now().isoformat(),
        }

    # ---------------------------------------------------------------------
    # R3: Volume spike — duży volume na jednej parze przez 30 sekund
    # ---------------------------------------------------------------------
    def _inject_volume_spike(self) -> dict:
        key = self.rng.choice(self._all_keys)
        fight_id, bookmaker = key

        self.books[key].inject_volume_spike(ticks=30)

        return {
            "anomaly_type":     "volume_spike",
            "fight_id":         fight_id,
            "bookmaker":        bookmaker,
            "spike_multiplier": 10.0,
            "spike_duration_ticks": 30,
            "timestamp":        datetime.now().isoformat(),
        }
