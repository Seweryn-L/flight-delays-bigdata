"""Offline diagnostics for osoba B delay classifier (no contract edits)."""

from __future__ import annotations

import json
import os
import sys
from pathlib import Path

DIAG = Path(__file__).resolve().parent
ROOT = DIAG.parents[1]
RPBD = ROOT.parent / "RPBD"

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

JDK = RPBD / ".tools" / "jdk" / "jdk-17.0.20.1+1"
if (JDK / "bin" / "java.exe").exists():
    os.environ["JAVA_HOME"] = str(JDK)
    os.environ["PATH"] = str(JDK / "bin") + os.pathsep + os.environ.get("PATH", "")

HADOOP = RPBD / ".tools" / "hadoop"
if (HADOOP / "bin" / "winutils.exe").exists():
    os.environ["HADOOP_HOME"] = str(HADOOP)
    os.environ["hadoop.home.dir"] = str(HADOOP)
    os.environ["PATH"] = str(HADOOP / "bin") + os.pathsep + os.environ.get("PATH", "")

from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.classification import GBTClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import OneHotEncoder, StringIndexer, VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

FLIGHTS = RPBD / "data" / "raw" / "flights" / "flights.parquet"
WEATHER_DIR = RPBD / "data" / "raw" / "weather"
MODEL_PATH = RPBD / "model" / "delay_gbt"
OUT_JSON = DIAG / "metrics.json"

ID_TO_IATA = {
    "10397": "ATL",
    "13930": "ORD",
    "11298": "DFW",
    "12478": "JFK",
    "12892": "LAX",
}
IATAS = list(dict.fromkeys(ID_TO_IATA.values()))

FULL_FEATURES = [
    "airport",
    "hour",
    "day_of_week",
    "month",
    "temperature_2m",
    "wind_speed_10m",
    "wind_gusts_10m",
    "precipitation",
    "cloud_cover",
]
WEATHER_FEATURES = FULL_FEATURES[4:]
CALENDAR_FEATURES = FULL_FEATURES[:4]

TRAIN_MONTHS = list(range(1, 10))
TEST_MONTHS = [10, 11, 12]
MAX_ITER = 30


def spark_session() -> SparkSession:
    return (
        SparkSession.builder.appName("diag-delay-gbt")
        .master("local[2]")
        .config("spark.driver.memory", "4g")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.pyspark.python", sys.executable)
        .config("spark.pyspark.driver.python", sys.executable)
        .getOrCreate()
    )


def map_airports(df: DataFrame) -> DataFrame:
    pairs = []
    for numeric_id, iata in ID_TO_IATA.items():
        pairs.extend((F.lit(numeric_id), F.lit(iata)))
    mapping = F.create_map(*pairs)
    origin = F.col("ORIGIN_AIRPORT").cast("string")
    numeric = origin.rlike("^[0-9]+$")
    return df.withColumn("origin_raw", origin).withColumn(
        "airport",
        F.when(~numeric, origin).otherwise(mapping[origin]),
    )


def read_flights(spark: SparkSession) -> DataFrame:
    df = spark.read.parquet(FLIGHTS.resolve().as_uri())
    renames = {
        "dep_delay": "DEPARTURE_DELAY",
        "crs_dep_time": "SCHEDULED_DEPARTURE",
        "day_of_week": "DAY_OF_WEEK",
    }
    for src, dst in renames.items():
        if src in df.columns and dst not in df.columns:
            df = df.withColumnRenamed(src, dst)
    if "YEAR" not in df.columns and "fl_date" in df.columns:
        df = (
            df.withColumn("FL_DATE", F.to_date("fl_date"))
            .withColumn("YEAR", F.year("FL_DATE"))
            .withColumn("MONTH", F.month("FL_DATE"))
            .withColumn("DAY", F.dayofmonth("FL_DATE"))
        )
    return map_airports(df)


def read_weather(spark: SparkSession) -> DataFrame:
    csv_path = WEATHER_DIR / "weather_hourly.csv"
    weather = spark.read.option("header", True).option("inferSchema", True).csv(
        csv_path.resolve().as_uri()
    )
    return weather.dropDuplicates(["airport", "year", "month", "day", "hour"])


def build_frame(flights: DataFrame, weather: DataFrame) -> DataFrame:
    kept = flights.filter(F.col("airport").isin(IATAS))
    scheduled = F.col("SCHEDULED_DEPARTURE").cast("double")
    hour = F.floor(scheduled / F.lit(100.0)).cast("int")
    cancelled_col = "CANCELLED" if "CANCELLED" in kept.columns else "cancelled"
    labelled = (
        kept.withColumn("hour", hour)
        .withColumn("year", F.col("YEAR").cast("int"))
        .withColumn("month", F.col("MONTH").cast("int"))
        .withColumn("day", F.col("DAY").cast("int"))
        .withColumn("day_of_week", F.col("DAY_OF_WEEK").cast("int"))
        .withColumn("departure_delay", F.col("DEPARTURE_DELAY").cast("double"))
        .withColumn("cancelled", F.col(cancelled_col).cast("double"))
        .filter(F.col("cancelled") == 0)
        .filter(F.col("departure_delay").isNotNull())
        .filter((F.col("hour") >= 0) & (F.col("hour") <= 23))
        .withColumn("delayed", (F.col("departure_delay") > F.lit(15)).cast("int"))
    )
    joined = labelled.join(weather, ["airport", "year", "month", "day", "hour"], "inner")
    return joined.dropna(subset=WEATHER_FEATURES)


def add_weights(train: DataFrame) -> DataFrame:
    counts = train.groupBy("delayed").count().collect()
    by_label = {int(r["delayed"]): int(r["count"]) for r in counts}
    negative, positive = by_label.get(0, 0), by_label.get(1, 0)
    total = negative + positive
    wp = total / (2.0 * positive)
    wn = total / (2.0 * negative)
    return train.withColumn(
        "weight",
        F.when(F.col("delayed") == 1, F.lit(wp)).otherwise(F.lit(wn)),
    )


def fit_pipeline(train: DataFrame, feature_names: list[str]) -> PipelineModel:
    numeric_cols = feature_names[1:]
    indexer = StringIndexer(inputCol="airport", outputCol="airport_idx", handleInvalid="keep")
    encoder = OneHotEncoder(inputCols=["airport_idx"], outputCols=["airport_oh"], handleInvalid="keep")
    assembler = VectorAssembler(
        inputCols=["airport_oh", *numeric_cols],
        outputCol="features",
        handleInvalid="skip",
    )
    gbt = GBTClassifier(
        labelCol="delayed",
        featuresCol="features",
        maxIter=MAX_ITER,
        maxDepth=5,
        seed=42,
    )
    if gbt.hasParam("weightCol"):
        gbt = gbt.setWeightCol("weight")
    pipeline = Pipeline(stages=[indexer, encoder, assembler, gbt])
    return pipeline.fit(train)


def auc(df: DataFrame) -> float:
    if df.count() == 0:
        return float("nan")
    return BinaryClassificationEvaluator(
        labelCol="delayed",
        rawPredictionCol="rawPrediction",
        metricName="areaUnderROC",
    ).evaluate(df)


def prob_col(df: DataFrame) -> DataFrame:
    return df.withColumn("delay_prob", vector_to_array("probability")[1])


def confusion_at_threshold(scored: DataFrame, threshold: float) -> dict:
    pred = scored.withColumn(
        "pred_t",
        F.when(F.col("delay_prob") >= threshold, F.lit(1)).otherwise(F.lit(0)),
    )
    rows = pred.groupBy("delayed", "pred_t").count().collect()
    table = {(int(r["delayed"]), int(r["pred_t"])): int(r["count"]) for r in rows}
    tp = table.get((1, 1), 0)
    fp = table.get((0, 1), 0)
    fn = table.get((1, 0), 0)
    tn = table.get((0, 0), 0)
    precision = tp / (tp + fp) if (tp + fp) else 0.0
    recall = tp / (tp + fn) if (tp + fn) else 0.0
    f1 = (2 * precision * recall / (precision + recall)) if (precision + recall) else 0.0
    return {
        "threshold": threshold,
        "tp": tp,
        "fp": fp,
        "fn": fn,
        "tn": tn,
        "precision": precision,
        "recall": recall,
        "f1": f1,
    }


def sweep_threshold(labels_probs: list[tuple[int, float]]) -> dict:
    best = {"f1": -1.0}
    for step in range(1001):
        t = step / 1000.0
        tp = fp = fn = 0
        for label, prob in labels_probs:
            pred = 1 if prob >= t else 0
            if pred == 1 and label == 1:
                tp += 1
            elif pred == 1 and label == 0:
                fp += 1
            elif pred == 0 and label == 1:
                fn += 1
        precision = tp / (tp + fp) if (tp + fp) else 0.0
        recall = tp / (tp + fn) if (tp + fn) else 0.0
        f1 = (2 * precision * recall / (precision + recall)) if (precision + recall) else 0.0
        if f1 > best["f1"]:
            best = {
                "threshold": t,
                "precision": precision,
                "recall": recall,
                "f1": f1,
                "tp": tp,
                "fp": fp,
                "fn": fn,
            }
    return best


def default_threshold_metrics(scored: DataFrame) -> dict:
    rows = scored.select("delayed", "prediction").groupBy("delayed", "prediction").count().collect()
    table = {(int(r["delayed"]), int(r["prediction"])): int(r["count"]) for r in rows}
    tp = table.get((1, 1), 0)
    fp = table.get((0, 1), 0)
    fn = table.get((1, 0), 0)
    precision = tp / (tp + fp) if (tp + fp) else 0.0
    recall = tp / (tp + fn) if (tp + fn) else 0.0
    f1 = (2 * precision * recall / (precision + recall)) if (precision + recall) else 0.0
    return {"threshold": 0.5, "precision": precision, "recall": recall, "f1": f1}


def feature_importance_names(model: PipelineModel, feature_names: list[str]) -> list[tuple[str, float]]:
    gbt = model.stages[-1]
    importances = list(gbt.featureImportances.toArray())
    airport_dims = len(importances) - len(feature_names) + 1
    labels = [f"airport_oh[{i}]" for i in range(airport_dims)] + feature_names[1:]
    pairs = sorted(zip(labels, importances), key=lambda x: -x[1])
    grouped: dict[str, float] = {}
    for name, value in pairs:
        if name.startswith("airport_oh"):
            grouped["airport"] = grouped.get("airport", 0.0) + value
        else:
            grouped[name] = grouped.get(name, 0.0) + value
    return sorted(grouped.items(), key=lambda x: -x[1])


def main() -> None:
    spark = spark_session()
    spark.sparkContext.setLogLevel("WARN")

    flights = read_flights(spark)
    weather = read_weather(spark)
    joined = build_frame(flights, weather)
    joined = joined.persist()
    train = add_weights(joined.filter(F.col("month").isin(TRAIN_MONTHS)))
    test = joined.filter(F.col("month").isin(TEST_MONTHS)).persist()

    train_pos = train.filter(F.col("delayed") == 1).count()
    train_neg = train.filter(F.col("delayed") == 0).count()
    test_pos = test.filter(F.col("delayed") == 1).count()
    test_total = test.count()
    test_rate = test_pos / test_total if test_total else 0.0

    feature_names = FULL_FEATURES
    model = fit_pipeline(train, feature_names)

    predictions = model.transform(test)
    overall_auc = auc(predictions)
    scored = prob_col(predictions.cache())

    per_airport = {}
    for ap in IATAS:
        subset = scored.filter(F.col("airport") == ap)
        per_airport[ap] = {
            "auc": auc(subset),
            "rows": subset.count(),
            "positive_rate": subset.filter(F.col("delayed") == 1).count() / max(subset.count(), 1),
        }

    threshold_default = default_threshold_metrics(scored)
    labels_probs = [
        (int(r["delayed"]), float(r["delay_prob"]))
        for r in scored.select("delayed", "delay_prob").collect()
    ]
    threshold_best = sweep_threshold(labels_probs)

    ablations: dict[str, float] = {}
    ablation_sets = {
        "full": FULL_FEATURES,
        "calendar_only": CALENDAR_FEATURES,
    }
    for w in WEATHER_FEATURES:
        ablation_sets[f"drop_{w}"] = [f for f in FULL_FEATURES if f != w]

    for name, feats in ablation_sets.items():
        if name == "full":
            ablations[name] = overall_auc
            continue
        m = fit_pipeline(train, feats)
        ablations[name] = auc(m.transform(test))

    importances = feature_importance_names(model, feature_names)

    payload = {
        "test_rows": test_total,
        "test_positive_rate": test_rate,
        "train_negative": train_neg,
        "train_positive": train_pos,
        "overall_auc": overall_auc,
        "per_airport_auc": per_airport,
        "threshold_0_5": threshold_default,
        "best_threshold_f1": threshold_best,
        "ablation_auc": ablations,
        "feature_importance_grouped": importances,
        "weather_auc_delta_vs_calendar": ablations["full"] - ablations["calendar_only"],
    }
    OUT_JSON.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    print(json.dumps(payload, indent=2))
    spark.stop()


if __name__ == "__main__":
    main()
