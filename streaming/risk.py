"""strumien v1: ryzyko zaklocen z regul na pogodzie, bez modelu.

czyta tematy opensky.states i weather.current, liczy w oknach 15 min per lotnisko
i zapisuje wynik do tematu alerts (schemat w contracts/schemas.json).
gdy model od B bedzie w /models/delay_gbt, add_risk() zastepuje sie scoringiem modelu.

uruchomienie na n1:
  spark-submit --master spark://n1:7077 --total-executor-cores 8 --executor-cores 2 \
    --executor-memory 4g --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 \
    streaming/risk.py
test na tematach dev-a-*:
  ... streaming/risk.py --prefix dev-a- --checkpoint hdfs://n1:9000/dev/a/ckpt
"""
import argparse

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (BooleanType, DoubleType, LongType, StringType,
                               StructField, StructType)

BOOTSTRAP = "n1:9092,n2:9092,n3:9092"

OPENSKY_SCHEMA = StructType([
    StructField("ts", LongType()),
    StructField("airport", StringType()),
    StructField("icao24", StringType()),
    StructField("callsign", StringType()),
    StructField("lat", DoubleType()),
    StructField("lon", DoubleType()),
    StructField("baro_altitude", DoubleType()),
    StructField("velocity", DoubleType()),
    StructField("true_track", DoubleType()),
    StructField("vertical_rate", DoubleType()),
    StructField("on_ground", BooleanType()),
])

WEATHER_SCHEMA = StructType([
    StructField("ts", LongType()),
    StructField("airport", StringType()),
    StructField("temperature_2m", DoubleType()),
    StructField("wind_speed_10m", DoubleType()),
    StructField("wind_gusts_10m", DoubleType()),
    StructField("precipitation", DoubleType()),
    StructField("cloud_cover", DoubleType()),
])

# progi do dostrojenia po obejrzeniu prawdziwych danych
GUST_MAX = 60.0     # km/h, od tej wartosci skladnik wiatru jest pelny
PRECIP_MAX = 5.0    # mm
CLOUD_MAX = 100.0   # procent
W_GUST, W_PRECIP, W_CLOUD = 0.5, 0.3, 0.2


def read_topic(spark: SparkSession, topic: str, schema: StructType) -> DataFrame:
    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", BOOTSTRAP)
           .option("subscribe", topic)
           .option("startingOffsets", "latest")
           .load())
    parsed = raw.select(F.from_json(F.col("value").cast("string"), schema).alias("m"))
    return parsed.select("m.*").withColumn("event_time", F.col("ts").cast("timestamp"))


def add_risk(df: DataFrame) -> DataFrame:
    """df ma kolumny gust, precip, cloud. dodaje risk (0-1), level i reason."""
    gust = F.coalesce(F.col("gust"), F.lit(0.0))
    precip = F.coalesce(F.col("precip"), F.lit(0.0))
    cloud = F.coalesce(F.col("cloud"), F.lit(0.0))

    p_gust = F.least(gust / GUST_MAX, F.lit(1.0)) * W_GUST
    p_precip = F.least(precip / PRECIP_MAX, F.lit(1.0)) * W_PRECIP
    p_cloud = F.least(cloud / CLOUD_MAX, F.lit(1.0)) * W_CLOUD

    out = df.withColumn("risk", F.round(p_gust + p_precip + p_cloud, 2))
    out = out.withColumn(
        "level",
        F.when(F.col("risk") >= 0.66, "high").when(F.col("risk") >= 0.33, "medium").otherwise("low"),
    )
    return out.withColumn(
        "reason",
        F.when(F.col("level") == "low", "spokojnie")
        .when((p_gust >= p_precip) & (p_gust >= p_cloud), "porywy wiatru")
        .when(p_precip >= p_cloud, "opady")
        .otherwise("zachmurzenie"),
    )


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--prefix", default="", help="prefiks tematow, np. dev-a- do testow")
    ap.add_argument("--checkpoint", default="hdfs://n1:9000/checkpoints/streaming-v1")
    ap.add_argument("--trigger", default="30 seconds")
    args = ap.parse_args()

    spark = SparkSession.builder.appName("risk-v1").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    states = read_topic(spark, args.prefix + "opensky.states", OPENSKY_SCHEMA)
    weather = read_topic(spark, args.prefix + "weather.current", WEATHER_SCHEMA)

    # jeden strumien z obu zrodel, brakujace kolumny wypelnia null
    events = (states.select("event_time", "airport", "icao24")
              .unionByName(weather.select("event_time", "airport", "wind_gusts_10m",
                                          "precipitation", "cloud_cover"),
                           allowMissingColumns=True))

    agg = (events.withWatermark("event_time", "15 minutes")
           .groupBy(F.window("event_time", "15 minutes"), "airport")
           .agg(F.approx_count_distinct("icao24").alias("aircraft"),
                F.max("wind_gusts_10m").alias("gust"),
                F.max("precipitation").alias("precip"),
                F.max("cloud_cover").alias("cloud"))
           .where(F.col("gust").isNotNull()))  # bez pogody w oknie nie liczymy ryzyka

    scored = add_risk(agg)
    out = scored.select(
        F.col("airport").alias("key"),
        F.to_json(F.struct(
            F.unix_timestamp(F.current_timestamp()).alias("ts"),
            "airport", "risk", "level", "reason", "aircraft")).alias("value"),
    )

    query = (out.writeStream.format("kafka")
             .option("kafka.bootstrap.servers", BOOTSTRAP)
             .option("topic", args.prefix + "alerts")
             .option("checkpointLocation", args.checkpoint)
             .outputMode("update")
             .trigger(processingTime=args.trigger)
             .start())
    query.awaitTermination()


if __name__ == "__main__":
    main()
