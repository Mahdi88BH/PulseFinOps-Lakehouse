"""Score les pods avec le classifieur queue_wait et écrit la table Gold
lakehouse.gold.queue_wait_predictions.

Cible du modèle : long_wait = (queue_wait_sec > 30). Aucun réentraînement :
on charge le .joblib et le metadata JSON (features + seuil de décision).

Lancement :
    spark-submit --master 'local[*]' /opt/app/spark/ml_predict.py

Variables d'environnement (valeurs par défaut entre parenthèses) :
    ML_ARTIFACTS_DIR  (/opt/app/ml_artifacts)
    ML_FEATURES_FILE  (pods_temporal_features.csv)
    ML_TARGET_TABLE   (lakehouse.gold.queue_wait_predictions)
"""
import json
import os
from datetime import datetime
from pathlib import Path

import joblib
import pandas as pd
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from common import build_spark_session

ARTIFACTS = Path(os.getenv("ML_ARTIFACTS_DIR", "/opt/app/ml_artifacts"))
MODEL_PATH = ARTIFACTS / "queue_wait_classifier.joblib"
META_PATH = ARTIFACTS / "queue_wait_classifier_metadata.json"
FEATURES_PATH = ARTIFACTS / os.getenv("ML_FEATURES_FILE", "pods_temporal_features.csv")
TARGET_TABLE = os.getenv("ML_TARGET_TABLE", "lakehouse.gold.queue_wait_predictions")
MODEL_VERSION = "rf300_d12_v1"

SCHEMA = StructType(
    [
        StructField("name", StringType(), False),
        StructField("proba_long_wait", DoubleType(), False),
        StructField("pred_long_wait", IntegerType(), False),
        StructField("threshold", DoubleType(), False),
        StructField("actual_long_wait", IntegerType(), True),
        StructField("model_version", StringType(), False),
        StructField("scored_at", TimestampType(), False),
    ]
)


def load_model():
    """Retourne (modèle, liste des features, seuil de décision)."""
    meta = json.loads(META_PATH.read_text(encoding="utf-8"))
    model = joblib.load(MODEL_PATH)
    return model, meta["features"], float(meta["threshold"])


def predict(df: pd.DataFrame, model, features, threshold: float) -> pd.DataFrame:
    """Calcule la probabilité de long wait et la classe prédite pour chaque pod."""
    missing = [c for c in features if c not in df.columns]
    if missing:
        raise ValueError(f"Features manquantes dans le dataset : {missing}")
    if df["name"].isna().any():
        raise ValueError("Des pods n'ont pas de 'name'.")

    proba = model.predict_proba(df[features])[:, 1]
    if not ((proba >= 0.0) & (proba <= 1.0)).all():
        raise ValueError("Probabilités hors de l'intervalle [0, 1].")

    out = pd.DataFrame(
        {
            "name": df["name"].astype(str),
            "proba_long_wait": proba.astype(float),
            "pred_long_wait": (proba >= threshold).astype(int),
            "threshold": threshold,
            "actual_long_wait": df["long_wait"] if "long_wait" in df.columns else None,
            "model_version": MODEL_VERSION,
        }
    )
    return out


def to_rows(preds: pd.DataFrame):
    """Convertit en tuples Python natifs conformes à SCHEMA."""
    now = datetime.utcnow()
    rows = []
    for r in preds.itertuples(index=False):
        actual = None if pd.isna(r.actual_long_wait) else int(r.actual_long_wait)
        rows.append(
            (
                r.name,
                float(r.proba_long_wait),
                int(r.pred_long_wait),
                float(r.threshold),
                actual,
                r.model_version,
                now,
            )
        )
    return rows


def main():
    model, features, threshold = load_model()
    df = pd.read_csv(FEATURES_PATH)
    preds = predict(df, model, features, threshold)

    spark = build_spark_session("ml_predict")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.gold")
    sdf = spark.createDataFrame(to_rows(preds), schema=SCHEMA)
    sdf.writeTo(TARGET_TABLE).using("iceberg").createOrReplace()

    n = len(preds)
    pct = preds["pred_long_wait"].mean()
    print(f"{n} pods scorés -> {TARGET_TABLE} ({pct:.1%} prédits 'long wait', seuil {threshold})")
    spark.stop()


if __name__ == "__main__":
    main()