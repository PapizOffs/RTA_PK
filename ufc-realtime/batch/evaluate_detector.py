"""
evaluate_detector.py
====================

JAK ŁĄCZYMY GROUND TRUTH Z ALERTAMI
-----------------------------------
Wstrzyknięta anomalia w ground_truth.jsonl ma timestamp. Alert detektora
ma window_start / window_end albo detected_at. Liczymy match jeśli:
  - fight_id się zgadza
  - timestamp wstrzyknięcia jest w przedziale [window_start - tolerance, window_end + tolerance]
  - (dla sharp/volume) bookmaker też się zgadza
  - typ anomalii się zgadza:
      sharp_move    ↔ R1
      steam_move    ↔ R2
      volume_spike  ↔ R3
      [każdy]       ↔ IF (ML alert łapie cokolwiek)

DEFINICJE
---------
TP (true positive)  — wstrzyknięta anomalia, którą detektor wyłapał (≥1 alert)
FN (false negative) — wstrzyknięta anomalia bez żadnego alertu pasującego do niej
FP (false positive) — alert detektora, który nie pasuje do żadnej wstrzykniętej

Precision = TP / (TP + FP)
Recall    = TP / (TP + FN)
F1        = 2 * P * R / (P + R)


"""

import argparse
import json
import sys
from collections import defaultdict
from datetime import datetime, timedelta


RULES_FOR_TYPE = {
    "sharp_move":   ["R1", "IF"],
    "steam_move":   ["R2", "IF"],
    "volume_spike": ["R3", "IF"],
}


def parse_dt(s: str) -> datetime:
    try:
        return datetime.fromisoformat(s)
    except Exception:
        return datetime.now()


def load_jsonl(path: str) -> list[dict]:
    out = []
    with open(path, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            try:
                out.append(json.loads(line))
            except json.JSONDecodeError as e:
                print(f"[warn] skipped malformed line: {e}", file=sys.stderr)
    return out


def match(gt: dict, alert: dict, tolerance_seconds: int = 60) -> bool:

    # 1. Walka się musi zgadzać
    if gt.get("fight_id") != alert.get("fight_id"):
        return False

    # 2. Typ pasuje?
    allowed_rules = RULES_FOR_TYPE.get(gt.get("anomaly_type"), [])
    if alert.get("rule") not in allowed_rules:
        return False

    # 3. Bukmacher (tylko dla sharp/volume — steam dotyczy wszystkich)
    if gt.get("anomaly_type") in ("sharp_move", "volume_spike") \
            and alert.get("rule") in ("R1", "R3"):
        if gt.get("bookmaker") != alert.get("bookmaker"):
            return False

    # 4. Czas — alert musi obejmować moment wstrzyknięcia
    gt_time = parse_dt(gt.get("timestamp", ""))

    # window_start/end (dla reguł R1/R2/R3) albo detected_at (dla IF)
    ws = alert.get("window_start")
    we = alert.get("window_end")

    if ws and we:
        start = parse_dt(ws) - timedelta(seconds=tolerance_seconds)
        end   = parse_dt(we) + timedelta(seconds=tolerance_seconds)
        return start <= gt_time <= end
    else:
        # IF alert — jednorazowy detected_at, używaj toleracji
        det = parse_dt(alert.get("detected_at", ""))
        return abs((det - gt_time).total_seconds()) <= tolerance_seconds * 2


def evaluate(gt_list: list[dict], alerts: list[dict],
             tolerance_seconds: int = 60) -> dict:

    # Zbierz unikalne reguły
    rules = sorted({a.get("rule") for a in alerts if a.get("rule")})
    if not rules:
        rules = ["R1", "R2", "R3", "IF"]

    results = {}

    for rule in rules:
        rule_alerts = [a for a in alerts if a.get("rule") == rule]
        # Które wstrzyknięte anomalie potencjalnie pasują tej regule?
        gt_in_scope = [
            g for g in gt_list
            if rule in RULES_FOR_TYPE.get(g.get("anomaly_type"), [])
        ]

        # TP: wstrzyknięte anomalie, które złapał JAKIŚ alert tej reguły
        tp_set = set()
        matched_alerts = set()
        for i, g in enumerate(gt_in_scope):
            for j, a in enumerate(rule_alerts):
                if match(g, a, tolerance_seconds):
                    tp_set.add(i)
                    matched_alerts.add(j)

        tp = len(tp_set)
        fn = len(gt_in_scope) - tp
        fp = len(rule_alerts) - len(matched_alerts)

        precision = tp / (tp + fp) if (tp + fp) > 0 else 0.0
        recall    = tp / (tp + fn) if (tp + fn) > 0 else 0.0
        f1        = 2 * precision * recall / (precision + recall) \
            if (precision + recall) > 0 else 0.0

        results[rule] = {
            "TP": tp, "FP": fp, "FN": fn,
            "precision": round(precision, 3),
            "recall":    round(recall, 3),
            "f1":        round(f1, 3),
            "n_alerts":  len(rule_alerts),
            "n_gt_in_scope": len(gt_in_scope),
        }

    return results


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--ground-truth", required=True,
                   help="Plik JSONL z wstrzykniętymi anomaliami (z producer.py)")
    p.add_argument("--alerts", required=True,
                   help="Plik JSONL z alertami detektora")
    p.add_argument("--tolerance-seconds", type=int, default=60,
                   help="Tolerancja czasowa dla matchowania (sekundy)")
    args = p.parse_args()

    gt_list = load_jsonl(args.ground_truth)
    alerts  = load_jsonl(args.alerts)

    print(f"Ground truth: {len(gt_list)} wstrzykiwań")
    by_type = defaultdict(int)
    for g in gt_list:
        by_type[g.get("anomaly_type", "?")] += 1
    print(f"  per typ: {dict(by_type)}")

    print(f"Alerty:        {len(alerts)} alertów")
    by_rule = defaultdict(int)
    for a in alerts:
        by_rule[a.get("rule", "?")] += 1
    print(f"  per reguła: {dict(by_rule)}")
    print()

    results = evaluate(gt_list, alerts, args.tolerance_seconds)

    # Tabelka wyników
    print(f"{'Reguła':<8} {'TP':>5} {'FP':>5} {'FN':>5} "
          f"{'Prec.':>8} {'Rec.':>8} {'F1':>8}   {'#alerts':>8} {'#GT':>6}")
    print("-" * 78)
    for rule, m in results.items():
        print(f"{rule:<8} {m['TP']:>5d} {m['FP']:>5d} {m['FN']:>5d} "
              f"{m['precision']:>8.3f} {m['recall']:>8.3f} {m['f1']:>8.3f}   "
              f"{m['n_alerts']:>8d} {m['n_gt_in_scope']:>6d}")
    print()

    # Interpretacja
    print("Interpretacja:")
    print("  - Wysoka Precision = mało false alarms (alerty są wiarygodne)")
    print("  - Wysoki Recall    = łapiemy większość prawdziwych anomalii")
    print("  - F1 to średnia harmoniczna obu — dobre podsumowanie")


if __name__ == "__main__":
    main()
