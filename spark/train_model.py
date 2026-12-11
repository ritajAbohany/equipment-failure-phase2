"""Train the Spark ML model used by the streaming job.

Phase 1 trained scikit-learn and XGBoost models. The streaming job in the
Week 12 video loads a Spark `PipelineModel`, so this script retrains the
Phase 1 approach with Spark MLlib:

    Phase 1 simulator -> Phase 1 cleaning/features -> chronological split
    -> Imputer(median) -> VectorAssembler -> GBTClassifier (Spark's
       gradient-boosted trees, the MLlib counterpart of XGBoost)
    -> model.write().overwrite().save(MODEL_DIR)   (same call as the video)

It also saves models/metrics.json (test scores and feature importances) and
models/thresholds.json (percentile limits for anomaly detection).
The script does nothing if a model already exists, unless FORCE_RETRAIN=true.
"""
import json
import os
import shutil
import tempfile
from datetime import datetime, timedelta
from pathlib import Path

from pyspark.ml import Pipeline
from pyspark.ml.classification import GBTClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import Imputer, VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import SparkSession, functions as F, types as T

from common.insights import HIGH_RISK, MEDIUM_RISK
from common.simulator import SENSOR_COLUMNS, simulate_batch
from features import FEATURES, prepare_features

MODEL_ROOT = Path(os.getenv("MODEL_ROOT", "/app/models"))
MODEL_DIR = MODEL_ROOT / "equipment_failure_gbt"
TRAIN_DAYS = int(os.getenv("TRAIN_DAYS", "10"))
ROWS_PER_DAY = int(os.getenv("ROWS_PER_DAY", "50000"))
FORCE_RETRAIN = os.getenv("FORCE_RETRAIN", "false").lower() == "true"
SEED = 42

CSV_SCHEMA = T.StructType([
    T.StructField("reading_id", T.LongType()),
    T.StructField("event_time", T.TimestampType()),
    T.StructField("group_id", T.IntegerType()),
    *[T.StructField(name, T.DoubleType()) for name in SENSOR_COLUMNS],
    T.StructField("label", T.IntegerType()),
])


def scores_at(frame, threshold):
    """Precision, recall and F1 of the failure class at one threshold."""
    row = (frame.withColumn("pred", (F.col("p_fail") >= threshold).cast("int"))
           .agg(F.sum(((F.col("pred") == 1) & (F.col("label") == 1)).cast("int")).alias("tp"),
                F.sum(((F.col("pred") == 1) & (F.col("label") == 0)).cast("int")).alias("fp"),
                F.sum(((F.col("pred") == 0) & (F.col("label") == 1)).cast("int")).alias("fn"))
           .first())
    precision = row.tp / (row.tp + row.fp) if row.tp + row.fp else 0.0
    recall = row.tp / (row.tp + row.fn) if row.tp + row.fn else 0.0
    f1 = 2 * precision * recall / (precision + recall) if precision + recall else 0.0
    return {"threshold": threshold, "precision": round(precision, 4),
            "recall": round(recall, 4), "f1": round(f1, 4)}


def main():
    if MODEL_DIR.exists() and (MODEL_ROOT / "metrics.json").exists() and not FORCE_RETRAIN:
        print(f"Model already exists at {MODEL_DIR}. Skipping training "
              "(set FORCE_RETRAIN=true to retrain).")
        return

    spark = (SparkSession.builder.master("local[*]")
             .appName("Equipment Failure - Train Spark ML model")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", 8)
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")

    # 1. Generate training data with the Phase 1 simulator (one CSV per day).
    data_dir = Path(tempfile.mkdtemp(prefix="equipment_"))
    for day in range(TRAIN_DAYS):
        simulate_batch(day, ROWS_PER_DAY).to_csv(
            data_dir / f"equipment_{day:03d}.csv", index=False,
            float_format="%.3f", date_format="%Y-%m-%d %H:%M:%S")
    raw = spark.read.csv(str(data_dir), header=True, schema=CSV_SCHEMA)
    print(f"Generated {TRAIN_DAYS * ROWS_PER_DAY:,} rows with the Phase 1 simulator.")

    # 2. Phase 1 cleaning and features.
    clean = prepare_features(raw.filter(F.col("label").isin(0, 1)
                                        & F.col("event_time").isNotNull()
                                        & F.col("group_id").between(1, 100)))

    # 3. Chronological split with a one-day gap (as in Phase 1).
    train_days = int(0.8 * TRAIN_DAYS)
    start = datetime(2025, 1, 1)
    train_end = F.lit(start + timedelta(days=train_days)).cast("timestamp")
    test_start = F.lit(start + timedelta(days=train_days + 1)).cast("timestamp")
    train = clean.filter(F.col("event_time") < train_end).cache()
    test = clean.filter(F.col("event_time") >= test_start)
    print(f"Train rows: {train.count():,} | Test rows: {test.count():,}")

    # 4. Spark ML pipeline.
    imputed = [f"{name}_imp" for name in FEATURES]
    pipeline = Pipeline(stages=[
        Imputer(inputCols=FEATURES, outputCols=imputed, strategy="median"),
        VectorAssembler(inputCols=imputed, outputCol="features"),
        GBTClassifier(featuresCol="features", labelCol="label",
                      maxIter=40, maxDepth=5, stepSize=0.1, seed=SEED),
    ])
    model = pipeline.fit(train)

    # 5. Evaluate on the later test period.
    predictions = model.transform(test).withColumn(
        "p_fail", vector_to_array("probability")[1])
    evaluator = BinaryClassificationEvaluator(labelCol="label",
                                              rawPredictionCol="rawPrediction")
    importances = model.stages[-1].featureImportances.toArray()
    metrics = {
        "model": "Spark MLlib GBTClassifier (40 trees, depth 5)",
        "train_rows": train.count(), "test_rows": test.count(),
        "test_failure_rate": round(test.agg(F.avg("label")).first()[0], 4),
        "roc_auc": round(evaluator.evaluate(predictions, {evaluator.metricName: "areaUnderROC"}), 4),
        "pr_auc": round(evaluator.evaluate(predictions, {evaluator.metricName: "areaUnderPR"}), 4),
        "at_high_threshold": scores_at(predictions, HIGH_RISK),
        "at_medium_threshold": scores_at(predictions, MEDIUM_RISK),
        "feature_importance": dict(sorted(
            {name: round(float(v), 4) for name, v in zip(FEATURES, importances)}.items(),
            key=lambda item: -item[1])),
    }

    # 6. Anomaly limits from the training data (percentiles).
    q = train.approxQuantile(["vibration_mm_s", "temperature_above_reference_c",
                              "hours_since_service"], [0.99, 0.90], 0.001)
    thresholds = {
        "vibration_mm_s": round(q[0][0], 3),                 # 99th percentile
        "temperature_above_reference_c": round(q[1][0], 3),  # 99th percentile
        "hours_since_service": round(q[2][1], 1),            # 90th percentile
        "pressure_bar_min": 5.8,
        "load_pct_max": 85.0,
    }

    # 7. Save, exactly like the video: model.write().overwrite().save(path)
    MODEL_ROOT.mkdir(parents=True, exist_ok=True)
    model.write().overwrite().save(str(MODEL_DIR))
    (MODEL_ROOT / "metrics.json").write_text(json.dumps(metrics, indent=2))
    (MODEL_ROOT / "thresholds.json").write_text(json.dumps(thresholds, indent=2))
    shutil.rmtree(data_dir, ignore_errors=True)

    print(json.dumps(metrics, indent=2))
    print("Anomaly thresholds:", thresholds)
    print(f"Saved model to {MODEL_DIR}")
    spark.stop()


if __name__ == "__main__":
    main()
