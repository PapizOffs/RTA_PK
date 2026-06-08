"""
fight_card.py
=============
Statyczne dane wejściowe dla generatora kursów: karta walk UFC 320 oraz lista
bukmacherów, których kursy będziemy symulować.

"""

# ---------------------------------------------------------------------------
# Karta walk
# ---------------------------------------------------------------------------
# 10 fikcyjnych (ale realistycznych) walk dla gali "UFC 320".
# `p_a_open` — kurs otwarcia w terminach prawdopodobieństwa. Im bliżej 0.5,
# tym bardziej wyrównana walka.
FIGHT_CARD = [
    {
        "fight_id":     "F01",
        "fighter_a":    "Jon Jones",
        "fighter_b":    "Tom Aspinall",
        "weight_class": "Heavyweight",
        "is_main_event": True,
        "p_a_open":     0.58,
    },
    {
        "fight_id":     "F02",
        "fighter_a":    "Islam Makhachev",
        "fighter_b":    "Charles Oliveira",
        "weight_class": "Lightweight",
        "is_main_event": False,
        "p_a_open":     0.68,
    },
    {
        "fight_id":     "F03",
        "fighter_a":    "Alex Pereira",
        "fighter_b":    "Magomed Ankalaev",
        "weight_class": "Light Heavyweight",
        "is_main_event": False,
        "p_a_open":     0.52,
    },
    {
        "fight_id":     "F04",
        "fighter_a":    "Sean O'Malley",
        "fighter_b":    "Merab Dvalishvili",
        "weight_class": "Bantamweight",
        "is_main_event": False,
        "p_a_open":     0.45,
    },
    {
        "fight_id":     "F05",
        "fighter_a":    "Ilia Topuria",
        "fighter_b":    "Max Holloway",
        "weight_class": "Featherweight",
        "is_main_event": False,
        "p_a_open":     0.63,
    },
    {
        "fight_id":     "F06",
        "fighter_a":    "Belal Muhammad",
        "fighter_b":    "Shavkat Rakhmonov",
        "weight_class": "Welterweight",
        "is_main_event": False,
        "p_a_open":     0.42,
    },
    {
        "fight_id":     "F07",
        "fighter_a":    "Dricus Du Plessis",
        "fighter_b":    "Sean Strickland",
        "weight_class": "Middleweight",
        "is_main_event": False,
        "p_a_open":     0.55,
    },
    {
        "fight_id":     "F08",
        "fighter_a":    "Brandon Royval",
        "fighter_b":    "Alexandre Pantoja",
        "weight_class": "Flyweight",
        "is_main_event": False,
        "p_a_open":     0.40,
    },
    {
        "fight_id":     "F09",
        "fighter_a":    "Valentina Shevchenko",
        "fighter_b":    "Manon Fiorot",
        "weight_class": "Women's Flyweight",
        "is_main_event": False,
        "p_a_open":     0.60,
    },
    {
        "fight_id":     "F10",
        "fighter_a":    "Arman Tsarukyan",
        "fighter_b":    "Justin Gaethje",
        "weight_class": "Lightweight",
        "is_main_event": False,
        "p_a_open":     0.57,
    },
]

# ---------------------------------------------------------------------------
# Bukmacherzy
# ---------------------------------------------------------------------------
# Cztery bukmacherów z różnymi charakterystykami.
BOOKMAKERS = [
    {"name": "DraftKings", "vig": 1.055, "volatility": 0.008},
    {"name": "FanDuel",    "vig": 1.060, "volatility": 0.008},
    {"name": "BetMGM",     "vig": 1.058, "volatility": 0.009},
    {"name": "Pinnacle",   "vig": 1.025, "volatility": 0.005},
]

BOOKMAKER_NAMES = [b["name"] for b in BOOKMAKERS]
FIGHT_IDS = [f["fight_id"] for f in FIGHT_CARD]
