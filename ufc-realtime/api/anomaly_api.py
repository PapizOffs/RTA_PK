"""
anomaly_api.py
==============
FastAPI serwujący wytrenowany model Isolation Forest.
"""

import os
import pickle

import numpy as np
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field


MODEL_PATH = os.environ.get("MODEL_PATH", "anomaly_model.pkl")

try:
    with open(MODEL_PATH, "rb") as f:
        _bundle = pickle.load(f)
    _model = _bundle["model"]
    _features = _bundle["features"]
    _metadata = _bundle.get("metadata", {})
    print(f"[api] Model załadowany: {MODEL_PATH}")
    print(f"[api] Cechy: {_features}")
    print(f"[api] Metadata: {_metadata}")
except FileNotFoundError:
    raise RuntimeError(
        f"Nie znaleziono modelu pod ścieżką: {MODEL_PATH}\n"
        f"Najpierw uruchom batch/generate_training_data.py + train_isolation_forest.ipynb,\n"
        f"a potem skopiuj anomaly_model.pkl do tego folderu."
    )



app = FastAPI(title="UFC Anomaly Detection API", version="1.0.0")


class Features(BaseModel):
    """Cechy jednego eventu wymagane do scoringu."""
    odds_a:       float = Field(..., gt=0, description="Kurs zawodnika A")
    odds_b:       float = Field(..., gt=0, description="Kurs zawodnika B")
    pct_change_5: float = Field(..., description="% zmiana odds_a vs 5 eventów temu")
    volume_ratio: float = Field(..., ge=0, description="volume / średnia ostatnich 10")


class ScoreResponse(BaseModel):
    is_anomaly:            bool
    anomaly_score:          float
    raw_decision_function: float
    model:                  str


@app.get("/health")
def health():
    return {"status": "ok", "model_loaded": _model is not None}


@app.get("/model-info")
def model_info():
    return {
        "type": "isolation_forest",
        "features": _features,
        **_metadata,
    }


@app.post("/score", response_model=ScoreResponse)
def score(features: Features):
    """
    Zwraca:
      is_anomaly            — bool, True jeśli model.predict == -1
      anomaly_score          — wartość w [0, 1], im wyżej tym bardziej anomalne
      raw_decision_function — surowy output decision_function (im mniej tym bardziej)
    """
    X = np.array([[
        features.odds_a,
        features.odds_b,
        features.pct_change_5,
        features.volume_ratio,
    ]])

    try:
        pred = int(_model.predict(X)[0])           
        raw  = float(_model.decision_function(X)[0])  
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Model error: {e}")


    normalized = float(np.clip(0.5 - raw, 0.0, 1.0))

    return ScoreResponse(
        is_anomaly=(pred == -1),
        anomaly_score=round(normalized, 4),
        raw_decision_function=round(raw, 4),
        model="isolation_forest",
    )
