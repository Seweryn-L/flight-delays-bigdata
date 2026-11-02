"""Hyperparameter search for delay classifier (person B). Spark local[2], stratified sample."""

from __future__ import annotations

import json
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
RPBD = Path(r"D:\studia\studia_4.1\RPBD")

FEATURE_NAMES = [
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

TRAIN_MONTHS = list(range(1, 10))
TEST_MONTHS = [10, 11, 12]
SAMPLE_TARGET = 100_000
RANDOM_SEED = 42

BTS_TO_IATA = {
    "10397": "ATL",
    "13930": "ORD",
    "11298": "DFW",
    "12478": "JFK",
    "12892": "LAX",
}
IATAS = list(BTS_TO_IATA.values())


def prepare_env() -> None:
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    for jdk_root in (RPBD / ".tools" / "jdk", ROOT / ".tools" / "jdk"):
        if not jdk_root.exists():
            continue
        homes = [p for p in jdk_root.iterdir() if (p / "bin" / "java.exe").exists()]
        if homes:
            os.environ["JAVA_HOME"] = str(homes[0])
            os.environ["PATH"] = str(homes[0] / "bin") + os.pathsep + os.environ.get("PATH", "")
            break
    for hadoop in (RPBD / ".tools" / "hadoop", ROOT / ".tools" / "hadoop"):
        if (hadoop / "bin" / "winutils.exe").exists():
            os.environ["HADOOP_HOME"] = str(hadoop)
            os.environ["hadoop.home.dir"] = str(hadoop)
            os.environ["PATH"] = str(hadoop / "bin") + os.pathsep + os.environ.get("PATH", "")
            break


prepare_env()

from pyspark.ml import Pipeline
from pyspark.ml.classification import GBTClassifier, LogisticRegression, RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import OneHotEncoder, StandardScaler, StringIndexer, VectorAssembler
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F


def to_uri(path: Path) -> str:
    return path.resolve().as_uri()


def spark_session() -> SparkSession:
    return (
        SparkSession.builder.appName("delay-model-search")
        .master("local[2]")
        .config("spark.driver.memory", "4g")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.pyspark.python", sys.executable)
        .config("spark.pyspark.driver.python", sys.executable)
        .config("spark.hadoop.fs.file.impl", "org.apache.hadoop.fs.RawLocalFileSystem")
        .getOrCreate()
    )


def map_airports(df: DataFrame) -> DataFrame:
    pairs = []
    for numeric_id, iata in BTS_TO_IATA.items():
        pairs.extend((F.lit(numeric_id), F.lit(iata)))
    mapping = F.create_map(*pairs)
    origin = F.col("ORIGIN_AIRPORT").cast("string")
    numeric = origin.rlike("^[0-9]+$")
    return df.withColumn("origin_raw", origin).withColumn(
        "airport",
        F.when(~numeric, origin).otherwise(mapping[origin]),
    )


def build_frame(flights: DataFrame, weather: DataFrame) -> DataFrame:
    kept = flights.filter(F.col("airport").isin(IATAS))
    scheduled = F.col("SCHEDULED_DEPARTURE").cast("double")
    hour = F.floor(scheduled / F.lit(100.0)).cast("int")
    labelled = (
        kept.withColumn("hour", hour)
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
    )
    joined = labelled.join(weather, ["airport", "year", "month", "day", "hour"], "inner")
    return joined.dropna(
        subset=[
            "temperature_2m",
            "wind_speed_10m",
            "wind_gusts_10m",
            "precipitation",
            "cloud_cover",
        ]
    )


def add_class_weights(train: DataFrame) -> DataFrame:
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


def make_pipeline(estimator, scale_lr: bool = False) -> Pipeline:
    indexer = StringIndexer(inputCol="airport", outputCol="airport_idx", handleInvalid="keep")
    encoder = OneHotEncoder(inputCols=["airport_idx"], outputCols=["airport_oh"], handleInvalid="keep")
    feature_out = "raw_features" if scale_lr else "features"
    assembler = VectorAssembler(
        inputCols=["airport_oh", *FEATURE_NAMES[1:]],
        outputCol=feature_out,
        handleInvalid="skip",
    )
    stages: list = [indexer, encoder, assembler]
    if scale_lr:
        stages.append(
            StandardScaler(inputCol="raw_features", outputCol="features", withStd=True, withMean=False)
        )
    stages.append(estimator.setFeaturesCol("features"))
    return Pipeline(stages=stages)


def positive_f1_from_counts(tp: int, fp: int, fn: int) -> float:
    precision = tp / (tp + fp) if (tp + fp) else 0.0
    recall = tp / (tp + fn) if (tp + fn) else 0.0
    if precision + recall == 0:
        return 0.0
    return 2 * precision * recall / (precision + recall)


def f1_metrics(labels: list[int], preds: list[int]) -> dict:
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
    return {
        "tp": tp,
        "fp": fp,
        "fn": fn,
        "tn": tn,
        "f1_positive": positive_f1_from_counts(tp, fp, fn),
    }


def threshold_metrics(labels: list[int], prob_pos: list[float]) -> dict:
    preds_05 = [1 if p >= 0.5 else 0 for p in prob_pos]
    at_05 = f1_metrics(labels, preds_05)
    best_f1 = 0.0
    best_t = 0.5
    for i in range(5, 96):
        t = i / 100.0
        preds = [1 if p >= t else 0 for p in prob_pos]
        f1 = f1_metrics(labels, preds)["f1_positive"]
        if f1 > best_f1:
            best_f1 = f1
            best_t = t
    return {
        "f1_at_0_5": at_05["f1_positive"],
        "f1_best": best_f1,
        "best_threshold": best_t,
    }


def evaluate_model(model, test: DataFrame) -> dict:
    predictions = model.transform(test)
    auc = BinaryClassificationEvaluator(
        labelCol="delayed",
        rawPredictionCol="rawPrediction",
        metricName="areaUnderROC",
    ).evaluate(predictions)
    rows = predictions.select("delayed", "probability").collect()
    labels = [int(r["delayed"]) for r in rows]
    prob_pos = [float(r["probability"][1]) for r in rows]
    f1s = threshold_metrics(labels, prob_pos)
    return {"auc": auc, **f1s}


def main() -> None:
    out_dir = Path(__file__).resolve().parent
    flights_path = RPBD / "data" / "raw" / "flights" / "flights.parquet"
    weather_path = RPBD / "data" / "raw" / "weather" / "weather_hourly.csv"

    spark = spark_session()
    spark.sparkContext.setLogLevel("WARN")

    flights = map_airports(spark.read.parquet(to_uri(flights_path)))
    weather = (
        spark.read.option("header", True)
        .option("inferSchema", True)
        .csv(to_uri(weather_path))
        .dropDuplicates(["airport", "year", "month", "day", "hour"])
    )
    joined = build_frame(flights, weather)
    total = joined.count()
    fraction = min(1.0, SAMPLE_TARGET / total)
    fractions = {month: fraction for month in range(1, 13)}
    sampled = joined.sampleBy("month", fractions, seed=RANDOM_SEED).cache()
    sample_count = sampled.count()
    month_counts = {
        int(row["month"]): int(row["count"]) for row in sampled.groupBy("month").count().collect()
    }

    train_base = sampled.filter(F.col("month").isin(TRAIN_MONTHS))
    test = sampled.filter(F.col("month").isin(TEST_MONTHS)).cache()
    test_count = test.count()

    configs: list[tuple[str, Pipeline, bool]] = []

    for depth in (3, 5, 8):
        for max_iter in (20, 50):
            for weighted in (False, True):
                gbt = GBTClassifier(
                    labelCol="delayed",
                    maxIter=max_iter,
                    maxDepth=depth,
                    seed=RANDOM_SEED,
                )
                if weighted:
                    gbt = gbt.setWeightCol("weight")
                name = f"gbt_d{depth}_i{max_iter}{'_w' if weighted else ''}"
                configs.append((name, make_pipeline(gbt), weighted))

    rf = RandomForestClassifier(labelCol="delayed", numTrees=50, maxDepth=12, seed=RANDOM_SEED)
    configs.append(("rf_d12_t50", make_pipeline(rf), False))
    rf_w = RandomForestClassifier(
        labelCol="delayed", numTrees=50, maxDepth=12, seed=RANDOM_SEED, weightCol="weight"
    )
    configs.append(("rf_d12_t50_w", make_pipeline(rf_w), True))

    lr = LogisticRegression(labelCol="delayed", maxIter=100, regParam=0.01, elasticNetParam=0.0)
    configs.append(("lr_l2", make_pipeline(lr, scale_lr=True), False))
    lr_w = LogisticRegression(
        labelCol="delayed", maxIter=100, regParam=0.01, elasticNetParam=0.0, weightCol="weight"
    )
    configs.append(("lr_l2_w", make_pipeline(lr_w, scale_lr=True), True))

    results = []
    for name, pipeline, weighted in configs:
        train = add_class_weights(train_base) if weighted else train_base
        print(f"Training {name}...", flush=True)
        model = pipeline.fit(train)
        metrics = evaluate_model(model, test)
        row = {"model": name, "class_weights": weighted, **metrics}
        results.append(row)
        print(json.dumps(row), flush=True)

    results.sort(key=lambda r: (r["auc"], r["f1_best"]), reverse=True)

    payload = {
        "flights": str(flights_path),
        "weather": str(weather_path),
        "joined_rows_before_sample": total,
        "sample_rows": sample_count,
        "sample_fraction_by_month": fraction,
        "month_counts_sample": month_counts,
        "train_months": TRAIN_MONTHS,
        "test_months": TEST_MONTHS,
        "test_rows": test_count,
        "feature_order": FEATURE_NAMES,
        "results": results,
    }
    (out_dir / "results.json").write_text(json.dumps(payload, indent=2), encoding="utf-8")
    print("Wrote results.json", flush=True)
    spark.stop()


if __name__ == "__main__":
    main()
