"""Compare baseline GBT vs baseline + train-only historical delay rates (person B experiment)."""

from __future__ import annotations

import json
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
DATA_ROOT = Path(r"D:\studia\studia_4.1\RPBD")

PYTHON = r"C:\Users\sewer\AppData\Local\Programs\Python\Python312\python.exe"
JDK_HOME = DATA_ROOT / ".tools" / "jdk" / "jdk-17.0.20.1+1"

os.environ["PYSPARK_PYTHON"] = PYTHON
os.environ["PYSPARK_DRIVER_PYTHON"] = PYTHON
if JDK_HOME.exists():
    os.environ["JAVA_HOME"] = str(JDK_HOME)
    os.environ["PATH"] = str(JDK_HOME / "bin") + os.pathsep + os.environ.get("PATH", "")

hadoop = ROOT / ".tools" / "hadoop"
if (hadoop / "bin" / "winutils.exe").exists():
    os.environ["HADOOP_HOME"] = str(hadoop)
    os.environ["hadoop.home.dir"] = str(hadoop)

from pyspark.ml import Pipeline
from pyspark.ml.classification import GBTClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import OneHotEncoder, StringIndexer, VectorAssembler
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

FLIGHTS_PATH = DATA_ROOT / "data" / "raw" / "flights" / "flights.parquet"
WEATHER_PATH = DATA_ROOT / "data" / "raw" / "weather" / "weather_hourly.csv"

IATAS = ["ATL", "ORD", "DFW", "JFK", "LAX"]
ID_TO_IATA = {
    "10397": "ATL",
    "13930": "ORD",
    "11298": "DFW",
    "12478": "JFK",
    "12892": "LAX",
}

BASE_FEATURES = [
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
PRIOR_FEATURES = ["prior_rate_ahd", "prior_rate_ah", "prior_rate_am"]
TRAIN_MONTHS = list(range(1, 10))
TEST_MONTHS = [10, 11, 12]
MAX_ITER = 30


def spark_session() -> SparkSession:
    return (
        SparkSession.builder.appName("prior-delay-gbt")
        .master("local[2]")
        .config("spark.driver.memory", "4g")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.pyspark.python", PYTHON)
        .config("spark.pyspark.driver.python", PYTHON)
        .getOrCreate()
    )


def map_airports(df: DataFrame) -> DataFrame:
    pairs: list = []
    for numeric_id, iata in ID_TO_IATA.items():
        pairs.extend((F.lit(numeric_id), F.lit(iata)))
    mapping = F.create_map(*pairs)
    origin = F.col("ORIGIN_AIRPORT").cast("string")
    numeric = origin.rlike("^[0-9]+$")
    return df.withColumn(
        "airport",
        F.when(~numeric, origin).otherwise(mapping[origin]),
    )


def build_frame(flights: DataFrame, weather: DataFrame) -> DataFrame:
    scheduled = F.col("SCHEDULED_DEPARTURE").cast("double")
    hour = F.floor(scheduled / F.lit(100.0)).cast("int")
    return (
        flights.filter(F.col("airport").isin(IATAS))
        .withColumn("hour", hour)
        .withColumn("year", F.col("YEAR").cast("int"))
        .withColumn("month", F.col("MONTH").cast("int"))
        .withColumn("day", F.col("DAY").cast("int"))
        .withColumn("day_of_week", F.col("DAY_OF_WEEK").cast("int"))
        .withColumn("departure_delay", F.col("DEPARTURE_DELAY").cast("double"))
        .withColumn("cancelled", F.col("CANCELLED").cast("double"))
        .filter(F.col("cancelled") == 0)
        .filter(F.col("departure_delay").isNotNull())
        .filter((F.col("hour") >= 0) & (F.col("hour") <= 23))
        .withColumn("delayed", (F.col("departure_delay") > F.lit(15)).cast("int"))
        .join(weather, ["airport", "year", "month", "day", "hour"], "inner")
        .dropna(
            subset=[
                "temperature_2m",
                "wind_speed_10m",
                "wind_gusts_10m",
                "precipitation",
                "cloud_cover",
            ]
        )
    )


def rate_table(train: DataFrame, group_cols: list[str], out_col: str) -> DataFrame:
    return train.groupBy(*group_cols).agg(F.avg("delayed").alias(out_col))


def attach_priors(df: DataFrame, train: DataFrame) -> tuple[DataFrame, float]:
    global_rate = train.agg(F.avg("delayed")).collect()[0][0]
    fallback = float(global_rate) if global_rate is not None else 0.0

    ahd = rate_table(train, ["airport", "hour", "day_of_week"], "prior_rate_ahd")
    ah = rate_table(train, ["airport", "hour"], "prior_rate_ah")
    am = rate_table(train, ["airport", "month"], "prior_rate_am")

    out = df.join(ahd, ["airport", "hour", "day_of_week"], "left")
    out = out.join(ah, ["airport", "hour"], "left")
    out = out.join(am, ["airport", "month"], "left")
    for col in PRIOR_FEATURES:
        out = out.withColumn(col, F.coalesce(F.col(col), F.lit(fallback)))
    return out, fallback


def class_weights(train: DataFrame) -> DataFrame:
    counts = train.groupBy("delayed").count().collect()
    by_label = {int(row["delayed"]): int(row["count"]) for row in counts}
    negative = by_label.get(0, 0)
    positive = by_label.get(1, 0)
    total = negative + positive
    if positive == 0 or negative == 0:
        return train.withColumn("weight", F.lit(1.0))
    weight_positive = total / (2.0 * positive)
    weight_negative = total / (2.0 * negative)
    return train.withColumn(
        "weight",
        F.when(F.col("delayed") == 1, F.lit(weight_positive)).otherwise(F.lit(weight_negative)),
    )


def fit_gbt(train: DataFrame, numeric_features: list[str]) -> Pipeline:
    indexer = StringIndexer(inputCol="airport", outputCol="airport_idx", handleInvalid="keep")
    encoder = OneHotEncoder(inputCols=["airport_idx"], outputCols=["airport_oh"], handleInvalid="keep")
    assembler = VectorAssembler(
        inputCols=["airport_oh", *numeric_features],
        outputCol="features",
        handleInvalid="skip",
    )
    gbt = (
        GBTClassifier(
            labelCol="delayed",
            featuresCol="features",
            maxIter=MAX_ITER,
            maxDepth=5,
            seed=42,
        )
        .setWeightCol("weight")
    )
    return Pipeline(stages=[indexer, encoder, assembler, gbt]).fit(train)


def confusion_f1(labels: list[int], preds: list[int]) -> dict:
    tp = fp = fn = tn = 0
    for y, p in zip(labels, preds):
        if y == 1 and p == 1:
            tp += 1
        elif y == 0 and p == 1:
            fp += 1
        elif y == 1 and p == 0:
            fn += 1
        else:
            tn += 1
    precision = tp / (tp + fp) if (tp + fp) else 0.0
    recall = tp / (tp + fn) if (tp + fn) else 0.0
    f1 = (2 * precision * recall / (precision + recall)) if (precision + recall) else 0.0
    return {"f1_positive": f1, "precision": precision, "recall": recall, "tp": tp, "fp": fp, "fn": fn, "tn": tn}


def evaluate_model(model: Pipeline, test: DataFrame) -> dict:
    predictions = model.transform(test)
    auc = BinaryClassificationEvaluator(
        labelCol="delayed",
        rawPredictionCol="rawPrediction",
        metricName="areaUnderROC",
    ).evaluate(predictions)

    rows = predictions.select("delayed", "probability").collect()
    labels = [int(r["delayed"]) for r in rows]
    probs = [float(r["probability"][1]) for r in rows]

    preds_05 = [1 if p >= 0.5 else 0 for p in probs]
    at_05 = confusion_f1(labels, preds_05)

    best_f1 = 0.0
    best_t = 0.5
    best_detail = at_05
    for step in range(1, 100):
        t = step / 100.0
        preds = [1 if p >= t else 0 for p in probs]
        detail = confusion_f1(labels, preds)
        if detail["f1_positive"] >= best_f1:
            best_f1 = detail["f1_positive"]
            best_t = t
            best_detail = detail

    return {
        "auc": auc,
        "f1_at_0_5": at_05["f1_positive"],
        "f1_best": best_detail["f1_positive"],
        "best_threshold": best_t,
        "precision_at_0_5": at_05["precision"],
        "recall_at_0_5": at_05["recall"],
        "precision_best": best_detail["precision"],
        "recall_best": best_detail["recall"],
    }


def main() -> None:
    spark = spark_session()
    spark.sparkContext.setLogLevel("WARN")

    flights = map_airports(spark.read.parquet(str(FLIGHTS_PATH)))
    weather = (
        spark.read.option("header", True)
        .option("inferSchema", True)
        .csv(str(WEATHER_PATH))
        .dropDuplicates(["airport", "year", "month", "day", "hour"])
    )
    joined = build_frame(flights, weather)

    train_raw = joined.filter(F.col("month").isin(TRAIN_MONTHS))
    test_raw = joined.filter(F.col("month").isin(TEST_MONTHS))
    train_with_prior, fallback = attach_priors(train_raw, train_raw)
    test_with_prior, _ = attach_priors(test_raw, train_raw)

    train_b = class_weights(train_raw)
    test_b = test_raw
    train_p = class_weights(train_with_prior)
    test_p = test_with_prior

    baseline_numeric = BASE_FEATURES[1:]
    prior_numeric = BASE_FEATURES[1:] + PRIOR_FEATURES

    print("Training baseline GBT...", flush=True)
    baseline_model = fit_gbt(train_b, baseline_numeric)
    print("Training prior-augmented GBT...", flush=True)
    prior_model = fit_gbt(train_p, prior_numeric)

    baseline_metrics = evaluate_model(baseline_model, test_b)
    prior_metrics = evaluate_model(prior_model, test_p)

    result = {
        "train_months": TRAIN_MONTHS,
        "test_months": TEST_MONTHS,
        "prior_global_fallback": fallback,
        "baseline": baseline_metrics,
        "with_prior": prior_metrics,
        "auc_delta": prior_metrics["auc"] - baseline_metrics["auc"],
    }
    print(json.dumps(result, indent=2))

    spark.stop()


if __name__ == "__main__":
    main()
