"""Score les pods avec le classifieur queue_wait (long_wait = queue_wait_sec > 30)
et écrit gold.queue_wait_predictions. Aucun réentraînement."""
import json
from pathlib import Path

import joblib
import pandas as pd

from common import get_spark  # adapter au nom réel dans spark/common.py
import os
ARTIFACTS = Path(os.getenv("ML_ARTIFACTS_DIR", "/opt/app/ml_artifacts"))
MODEL_PATH = ARTIFACTS / "queue_wait_classifier.joblib"
META_PATH = ARTIFACTS / "queue_wait_classifier_metadata.json"
FEATURES_PATH = ARTIFACTS / "pods_temporal_features.csv"
TARGET_TABLE = "lakehouse.gold.queue_wait_predictions"


def load_model():
    meta = json.loads(META_PATH.read_text())
    return joblib.load(MODEL_PATH), meta["features"], meta["threshold"]


def predict(df: pd.DataFrame, model, features, threshold) -> pd.DataFrame:
    missing = set(features) - set(df.columns)
    if missing:
        raise ValueError(f"Features manquantes: {sorted(missing)}")
    proba = model.predict_proba(df[features])[:, 1]
    out = df[["name"]].copy()
    out["proba_long_wait"] = proba
    out["pred_long_wait"] = (proba >= threshold).astype(int)
    out["threshold"] = threshold
    out["model_version"] = "rf300_d12_v1"
    out["scored_at"] = pd.Timestamp.utcnow().tz_localize(None)
    return out


def main():
    model, features, threshold = load_model()
    df = pd.read_csv(FEATURES_PATH)
    preds = predict(df, model, features, threshold)

    spark = get_spark("ml_predict")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.gold")
    (spark.createDataFrame(preds)
          .writeTo(TARGET_TABLE)
          .using("iceberg")
          .createOrReplace())
    print(f"{len(preds)} pods scorés -> {TARGET_TABLE} "
          f"({preds.pred_long_wait.mean():.1%} prédits 'long wait')")


if __name__ == "__main__":
    main()