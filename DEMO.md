# Demo runbook 


---

## Krok 0 — projekt do JupyterLaba

```bash
cp -r "/Users/papiz/Documents/Claude/Projects/Real-Time Analysis/ufc-realtime" \
      ~/jupyterlab-project/work/
```

W JupyterLabie (http://localhost:8999, hasło `root`).

## Krok 1 —  topiki

JupyterLab → File → New → Terminal (terminal #1):

```bash
kafka/bin/kafka-topics.sh --create --topic ufc-odds   --partitions 3 --bootstrap-server broker:9092
kafka/bin/kafka-topics.sh --create --topic ufc-alerts --partitions 3 --bootstrap-server broker:9092
kafka/bin/kafka-topics.sh --list --bootstrap-server broker:9092
```

## Krok 2 —  deps

```bash
pip install kafka-python fastapi uvicorn requests scikit-learn pandas streamlit plotly
```

## Krok 3 —  model (komponent wsadowy)

```bash
cd ~/work/ufc-realtime/batch
python generate_training_data.py --n-events 10000 --out training_data.csv
jupyter nbconvert --to notebook --execute train_isolation_forest.ipynb \
    --output train_isolation_forest_executed.ipynb
cp anomaly_model.pkl ../api/
```


## Krok 4 —  FastAPI (terminal #2)

```bash
cd ~/work/ufc-realtime/api
uvicorn anomaly_api:app --host 0.0.0.0 --port 8001
```


## Krok 5 —  producent (terminal #3)

```bash
cd ~/work/ufc-realtime/producer
python producer.py \
    --mode kafka --bootstrap broker:9092 \
    --events-per-tick 4 \
    --sharp-prob 0.03 --steam-prob 0.02 --volume-prob 0.03 \
    --ground-truth-file ../data/ground_truth.jsonl
```


## Krok 6 —  detektor regułowy (terminal #4)

```bash
cd ~/work/ufc-realtime/streaming
spark-submit \
    --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.0-preview2 \
    detector_rules.py
```


## Krok 7 —  ml_consumer (terminal #5)

```bash
cd ~/work/ufc-realtime/streaming
python ml_consumer.py --bootstrap broker:9092 --api-url http://localhost:8001/score
```


## Krok 8 — Podgląd alertów (terminal #6) 

```bash
cd ~/work/ufc-realtime/streaming
python alerts_viewer.py --bootstrap broker:9092
```


## Krok 9 — Dashboard Streamlit (terminal #7)

```bash
cd ~/work/ufc-realtime/dashboard
streamlit run app.py --server.port 8501 --server.address 0.0.0.0
```
