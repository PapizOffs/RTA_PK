"""
odds_simulator.py
=================
Symulator stanu kursu dla pojedynczej pary (walka, bukmacher).

"""

import random


class OddsBook:
    """
    Stan kursu dla jednej pary (walka, bukmacher).

    Atrybuty:
        fight     : słownik walki (z fight_card.py)
        bookmaker : słownik bukmachera
        p_a       : aktualne implikowane prawdopodobieństwo wygranej zawodnika A
        odds_a    : aktualny kurs zawodnika A (wyliczany z p_a)
        odds_b    : aktualny kurs zawodnika B
        volume_base : bazowa intensywność typowań (volume) dla tego booka
        pending_shocks : lista zaplanowanych szoków do prawdopodobieństwa
        volume_spike_remaining : liczba ticków, w których volume jest pomnożony 10x
    """

    MIN_ODDS = 1.01
    MAX_ODDS = 50.0
    MIN_P = 0.05
    MAX_P = 0.95

    def __init__(self, fight: dict, bookmaker: dict, rng: random.Random):
        self.fight = fight
        self.bookmaker = bookmaker
        self.rng = rng


        self.p_a = fight["p_a_open"]

        self.volume_base = rng.uniform(80, 200)


        self.pending_shocks: list[tuple[float, int]] = []
        self.volume_spike_remaining = 0

        self._recompute_odds()


    def advance(self) -> None:
        shock = self._consume_shock()
        drift = self.rng.gauss(0, self.bookmaker["volatility"])
        self.p_a = max(self.MIN_P, min(self.MAX_P, self.p_a + drift + shock))

        if self.volume_spike_remaining > 0:
            self.volume_spike_remaining -= 1

        self._recompute_odds()

    def _consume_shock(self) -> float:
        if not self.pending_shocks:
            return 0.0

        total_delta, n_ticks = self.pending_shocks[0]
        per_tick = total_delta / n_ticks
        n_ticks -= 1
        if n_ticks <= 0:
            self.pending_shocks.pop(0)
        else:
            self.pending_shocks[0] = (total_delta - per_tick, n_ticks)
        return per_tick

    def _recompute_odds(self) -> None:
        vig = self.bookmaker["vig"]
        self.odds_a = max(self.MIN_ODDS, min(self.MAX_ODDS, round(vig / self.p_a, 2)))
        self.odds_b = max(self.MIN_ODDS, min(self.MAX_ODDS, round(vig / (1 - self.p_a), 2)))


    def snapshot(self) -> dict:
        mult = 10.0 if self.volume_spike_remaining > 0 else 1.0
        volume = int(max(1, self.rng.gauss(self.volume_base, self.volume_base * 0.2) * mult))

        return {
            "odds_a": self.odds_a,
            "odds_b": self.odds_b,
            "volume": volume,
        }


    def inject_shock(self, total_delta: float, n_ticks: int = 3) -> None:
        self.pending_shocks.append((total_delta, max(1, n_ticks)))

    def inject_volume_spike(self, ticks: int = 30) -> None:
        self.volume_spike_remaining = max(self.volume_spike_remaining, ticks)


def build_books(fight_card: list, bookmakers: list, rng: random.Random) -> dict:
    books = {}
    for fight in fight_card:
        for bm in bookmakers:
            key = (fight["fight_id"], bm["name"])
            books[key] = OddsBook(fight, bm, rng)
    return books
