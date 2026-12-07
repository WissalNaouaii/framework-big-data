"""
train_model.py - Predict the taxi fare (fare_amount) with Spark MLlib.

Supervised regression problem:
    target   y = fare_amount (USD)
    features X = pickup_hour, pickup_dayofweek, trip_distance,
                 passenger_count, PULocationID
These are all known when the trip *starts* (distance being estimated by a
routing service), so the model could be used to show an estimated price.

Pipeline:
  1. load the CSV from HDFS (explicit schema = no costly schema inference)
  2. feature engineering (hour, day of week from the pickup datetime)
  3. outlier filtering (fare 2.50-200 $, distance 0-100 miles)
  4. random 80 % / 20 % train / test split
  5. train two models: Linear Regression (baseline) and Random Forest
  6. evaluate RMSE, MAE, R2 on the test set
  7. save the best model and a sample of predictions

Run inside the spark-master container:
  /spark/bin/spark-submit --master spark://spark-master:7077 \
      --driver-memory 1g --executor-memory 1g /opt/project/ml/train_model.py
Outputs (on Windows, thanks to the bind mount ../ml:/opt/project/ml):
  ml/metrics.json, ml/predictions.csv, ml/model/  (+ hdfs:///models/fare_model)
"""

import argparse
import csv
import json
import time

from pyspark.ml import Pipeline
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import LinearRegression, RandomForestRegressor
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (DoubleType, IntegerType, StringType,
                               StructField, StructType)

parser = argparse.ArgumentParser()
parser.add_argument("--input", default="hdfs://namenode:9000/data/taxi/taxi_sample.csv")
parser.add_argument("--sample", type=float, default=0.3,
                    help="fraction of the cleaned data used (memory of the laptop cluster)")
parser.add_argument("--out", default="/opt/project/ml")
args = parser.parse_args()

spark = (SparkSession.builder.appName("taxi-fare-prediction")
         .config("spark.sql.shuffle.partitions", "8")
         # The Spark containers do not read hadoop.env: without this, files
         # written to HDFS get the client default replication (3) and are
         # "under-replicated" on our 2-DataNode cluster.
         .config("spark.hadoop.dfs.replication", "2")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

# ---------------------------------------------------------------------------
# 1. Load from HDFS with an explicit schema (same 19 columns as the CSV)
# ---------------------------------------------------------------------------
SCHEMA = StructType([
    StructField("VendorID", IntegerType()),
    StructField("tpep_pickup_datetime", StringType()),
    StructField("tpep_dropoff_datetime", StringType()),
    StructField("passenger_count", IntegerType()),
    StructField("trip_distance", DoubleType()),
    StructField("RatecodeID", IntegerType()),
    StructField("store_and_fwd_flag", StringType()),
    StructField("PULocationID", IntegerType()),
    StructField("DOLocationID", IntegerType()),
    StructField("payment_type", IntegerType()),
    StructField("fare_amount", DoubleType()),
    StructField("extra", DoubleType()),
    StructField("mta_tax", DoubleType()),
    StructField("tip_amount", DoubleType()),
    StructField("tolls_amount", DoubleType()),
    StructField("improvement_surcharge", DoubleType()),
    StructField("total_amount", DoubleType()),
    StructField("congestion_surcharge", DoubleType()),
    StructField("Airport_fee", DoubleType()),
])
raw = spark.read.csv(args.input, header=True, schema=SCHEMA)

# ---------------------------------------------------------------------------
# 2. Feature engineering
# ---------------------------------------------------------------------------
pickup = F.to_timestamp("tpep_pickup_datetime")
df = (raw
      .withColumn("pickup_hour", F.hour(pickup))             # 0..23
      .withColumn("pickup_dayofweek", F.dayofweek(pickup))   # 1 = Sunday .. 7 = Saturday
      .select("pickup_hour", "pickup_dayofweek", "trip_distance",
              "passenger_count", "PULocationID", "fare_amount"))

# ---------------------------------------------------------------------------
# 3. Cleaning: remove impossible / extreme values (see dataset description)
# ---------------------------------------------------------------------------
df = (df.where(F.col("fare_amount").between(2.5, 200))
        .where((F.col("trip_distance") > 0) & (F.col("trip_distance") < 100))
        .where(F.col("passenger_count").isNotNull())      # 4.7 % "flex" rows have no passenger count
        .where(F.col("pickup_hour").isNotNull()))

df = df.sample(fraction=args.sample, seed=42).cache()
n_rows = df.count()
print("Rows used after cleaning and {:.0%} sampling: {:,}".format(args.sample, n_rows))

# ---------------------------------------------------------------------------
# 4. Train / test split (80 / 20, fixed seed for reproducibility)
# ---------------------------------------------------------------------------
train, test = df.randomSplit([0.8, 0.2], seed=42)
train = train.cache()
test = test.cache()
n_train, n_test = train.count(), test.count()
print("Train: {:,} rows   Test: {:,} rows".format(n_train, n_test))

FEATURES = ["pickup_hour", "pickup_dayofweek", "trip_distance", "passenger_count", "PULocationID"]
# MLlib models expect all features in ONE vector column named "features"
assembler = VectorAssembler(inputCols=FEATURES, outputCol="features")

models = {
    # Baseline: fare = a0 + a1*hour + a2*day + a3*distance + ...  (a straight line)
    "LinearRegression": LinearRegression(featuresCol="features", labelCol="fare_amount",
                                         maxIter=50),
    # Ensemble of 30 decision trees, each trained on a bootstrap sample;
    # captures non-linear effects (airport zones, rush hours, flat fares).
    "RandomForest": RandomForestRegressor(featuresCol="features", labelCol="fare_amount",
                                          numTrees=30, maxDepth=10, maxBins=64, seed=42),
}

evaluators = {m: RegressionEvaluator(labelCol="fare_amount", predictionCol="prediction", metricName=m)
              for m in ("rmse", "mae", "r2")}

# ---------------------------------------------------------------------------
# 5-6. Train each model, evaluate it on the (unseen) test set
# ---------------------------------------------------------------------------
results, fitted = {}, {}
for name, estimator in models.items():
    start = time.time()
    pipeline_model = Pipeline(stages=[assembler, estimator]).fit(train)
    train_seconds = time.time() - start
    predictions = pipeline_model.transform(test)
    results[name] = {k: round(ev.evaluate(predictions), 4) for k, ev in evaluators.items()}
    results[name]["train_seconds"] = round(train_seconds, 1)
    fitted[name] = pipeline_model
    print("{:<17} RMSE={rmse:.3f}  MAE={mae:.3f}  R2={r2:.4f}  ({train_seconds}s)".format(name, **results[name]))

best = min(results, key=lambda n: results[n]["rmse"])  # lowest error wins
print("Best model:", best)

# Model interpretation
lr_model = fitted["LinearRegression"].stages[-1]
rf_model = fitted["RandomForest"].stages[-1]
interpretation = {
    "linear_coefficients": dict(zip(FEATURES, [round(c, 4) for c in lr_model.coefficients])),
    "linear_intercept": round(lr_model.intercept, 4),
    "rf_feature_importances": dict(zip(FEATURES, [round(float(v), 4) for v in rf_model.featureImportances])),
}
print(json.dumps(interpretation, indent=2))

# ---------------------------------------------------------------------------
# 7. Save: best model (local + HDFS), metrics, sample of predictions
# ---------------------------------------------------------------------------
fitted[best].write().overwrite().save("file://" + args.out + "/model")
fitted[best].write().overwrite().save("hdfs://namenode:9000/models/fare_model")

with open(args.out + "/metrics.json", "w") as f:
    json.dump({"rows_used": n_rows, "train_rows": n_train, "test_rows": n_test,
               "sample_fraction": args.sample, "features": FEATURES,
               "models": results, "best_model": best, **interpretation}, f, indent=2)

sample = (fitted[best].transform(test)
          .select(*FEATURES, "fare_amount", F.round("prediction", 2).alias("prediction"))
          .orderBy(F.rand(seed=1)).limit(3000).collect())
with open(args.out + "/predictions.csv", "w", newline="") as f:
    w = csv.writer(f)
    w.writerow(FEATURES + ["fare_amount", "prediction"])
    for r in sample:
        w.writerow([r[c] for c in FEATURES] + [r["fare_amount"], r["prediction"]])

print("Saved: model/, metrics.json, predictions.csv in", args.out)
spark.stop()
