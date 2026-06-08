# UFC Real-Time Betting Anomaly Detection

> Projekt zaliczeniowy z przedmiotu **Analiza danych w czasie rzeczywistym**.

Real-time pipeline wykrywania anomalii w kursach bukmacherskich UFC: Python generator z wstrzykiwanymi trzema typami anomalii (sharp move / steam move / volume spike) publikuje na Kafkę ticki kursowe 4 bukmacherów, a Spark Structured Streaming czyta strumień, okienkuje go z watermarkiem i stosuje dwa równoległe detektory — regułowy (Z-score + multi-bookmaker correlation) oraz nienadzorowany Isolation Forest trenowany batchowo i serwowany przez FastAPI. Alerty lecą na drugi topic Kafki, wizualizowane są przez dashboard Streamlit, a całość spina docker-compose z infrastrukturą kursową.

## Architektura

```
                    ┌──────────────────────────────────────────────────────┐
                    │           docker-compose (jupyterlab-project)         │
                    │  ┌────────┐  ┌─────────────┐  ┌───────────┐          │
   ┌──────────┐     │  │ Kafka  │  │ Spark SSS   │  │ FastAPI    │         │
   │ producer │────▶│  │  topic │─▶│  detector_  │─▶│  /score   │          │
   │   .py    │     │  │  ufc-  │  │  rules.py   │  │ (Isolation│          │
   │          │     │  │  odds  │  │  detector_  │  │  Forest)  │          │
   │ + ground │     │  │        │◀─│  ml.py      │◀─┘           │          │
   │  truth   │     │  └────────┘  └─────────────┘                          │
   └──────────┘     │       │                                              │
                    │       │       ┌────────┐    ┌──────────────┐         │
                    │       └──────▶│  topic │───▶│ Streamlit    │         │
                    │               │  ufc-  │    │  dashboard    │        │
                    │               │ alerts │    └──────────────┘         │
                    │               └────────┘                              │
                    └──────────────────────────────────────────────────────┘
                                          ▲
                                          │
                                   ┌──────────────┐
                                   │ batch trainer │
                                   │ Isolation     │
                                   │ Forest .pkl   │
                                   └──────────────┘
```

## Struktura repo

```
ufc-realtime/
├── README.md           
├── DEMO.md            ← instrukcja krok-po-kroku jak odpalić
├── requirements.txt
├── docker-compose.yml  ← (Faza 6) — rozszerza jupyterlab-project
│
├── producer/           ← FAZA 1+2: generator kursów + producent Kafka
│   ├── fight_card.py
│   ├── odds_simulator.py
│   ├── anomaly_injector.py
│   ├── producer.py
│   └── consumer_test.py
│
├── streaming/          ← FAZA 3+4: Spark Structured Streaming
│   ├── detector_rules.py     ← reguły R1/R2/R3
│   └── detector_ml.py        ← wywołuje FastAPI per event
│
├── batch/              ← FAZA 5: trening modelu offline
│   ├── train_isolation_forest.ipynb
│   └── anomaly_model.pkl
│
├── api/                ← FAZA 5: FastAPI serwujący Isolation Forest
│   └── anomaly_api.py
│
├── dashboard/          ← FAZA 6: Streamlit
│   └── app.py
│
├── data/
│   ├── ground_truth.jsonl    ← log wstrzykiwanych anomalii (do ewaluacji)
│   └── fights_card.json      ← karta walk (statyczna)
│
├── notebooks/          ← eksploracja danych, sanity checks
└── docs/               ← diagramy, opis architektury
```

## Status faz

- [x] **Faza 1** — generator kursów z 3 typami anomalii (stdout mode)
- [x] **Faza 2** — producent Kafka + konsument testowy
- [x] **Faza 3** — Spark Structured Streaming: parsowanie + okna
- [x] **Faza 4** — detekcja regułowa R1/R2/R3 → topic `ufc-alerts`
- [x] **Faza 5** — Isolation Forest (batch) + FastAPI + ml_consumer
- [x] **Faza 6** — dashboard Streamlit + diagram architektury


