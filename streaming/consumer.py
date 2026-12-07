"""
consumer.py - Real-time analysis of the taxi event stream with PySpark
Structured Streaming.

Source : TCP socket fed by streaming/producer.py (one JSON event per line).
Engine : Spark 3.2.1 Structured Streaming (the current streaming API of
         Spark; the older DStream API "pyspark.streaming" is deprecated).

Every 30-second window of EVENT time we compute:
  1. trips per minute  (= trips in the window x 2) and the average fare;
  2. the average fare and number of trips per pickup zone;
  3. the top 3 busiest zones of the window.

Results are
  - printed on the console at each window,
  - appended to HDFS   (hdfs://namenode:9000/streaming/output/...),
  - appended to local CSV files (streaming/results/, used by the charts).

Run inside the spark-master container (see streaming/README in the report):
  /spark/bin/spark-submit --master spark://spark-master:7077 \
      /opt/project/streaming/consumer.py --host host.docker.internal --port 9999 --duration 600
"""

import argparse
import csv
import os
import time

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (DoubleType, IntegerType, StringType,
                               StructField, StructType)

# ---------------------------------------------------------------------------
# Command-line options
# ---------------------------------------------------------------------------
parser = argparse.ArgumentParser()
parser.add_argument("--host", default="host.docker.internal", help="producer host")
parser.add_argument("--port", type=int, default=9999, help="producer port")
parser.add_argument("--window", default="30 seconds", help="tumbling window size")
parser.add_argument("--duration", type=int, default=0, help="stop after N seconds (0 = run forever)")
parser.add_argument("--hdfs-out", default="hdfs://namenode:9000/streaming/output")
parser.add_argument("--local-out", default="/opt/project/streaming/results")
args = parser.parse_args()

spark = (SparkSession.builder
         .appName("taxi-streaming")
         # few shuffle partitions: the stream is small, 200 (default) would
         # create 200 tiny tasks for every micro-batch
         .config("spark.sql.shuffle.partitions", "4")
         # The Spark containers do not read hadoop.env: without this, files
         # written to HDFS get the client default replication (3) and are
         # "under-replicated" on our 2-DataNode cluster.
         .config("spark.hadoop.dfs.replication", "2")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

# ---------------------------------------------------------------------------
# 1. Source: read the socket as an unbounded table of text lines ("value")
# ---------------------------------------------------------------------------
lines = (spark.readStream
         .format("socket")
         .option("host", args.host)
         .option("port", args.port)
         .load())

# ---------------------------------------------------------------------------
# 2. Parse each JSON line into typed columns
# ---------------------------------------------------------------------------
EVENT_SCHEMA = StructType([
    StructField("timestamp", StringType()),       # "2026-12-07 14:03:12"
    StructField("pickup_zone", IntegerType()),
    StructField("zone_name", StringType()),
    StructField("borough", StringType()),
    StructField("fare", DoubleType()),
    StructField("trip_distance", DoubleType()),
    StructField("passenger_count", IntegerType()),
])

events = (lines
          .select(F.from_json(F.col("value"), EVENT_SCHEMA).alias("e"))
          .select("e.*")
          .withColumn("event_time", F.to_timestamp("timestamp"))
          .where(F.col("event_time").isNotNull() & F.col("fare").isNotNull()))

# ---------------------------------------------------------------------------
# 3. Windowed aggregation per (30 s window, zone)
#
# - window(event_time, "30 seconds") assigns each event to a tumbling window
#   according to WHEN THE TRIP HAPPENED (event time), not when Spark got it.
# - withWatermark("event_time", "10 seconds"): Spark waits up to 10 s for
#   late events, then considers the window final, emits it once ("append"
#   output mode) and drops its state from memory.
#
# We aggregate per (window, zone) in a single query because a socket source
# opens one connection per query; the global per-window metrics and the
# top 3 are derived from this result in foreachBatch (step 4).
# ---------------------------------------------------------------------------
per_zone = (events
            .withWatermark("event_time", "10 seconds")
            .groupBy(F.window("event_time", args.window).alias("w"),
                     "pickup_zone", "zone_name", "borough")
            .agg(F.count("*").alias("trips"),
                 F.sum("fare").alias("fare_sum"),
                 F.avg("fare").alias("avg_fare"),
                 F.avg("trip_distance").alias("avg_distance"))
            .select(F.col("w.start").alias("window_start"),
                    F.col("w.end").alias("window_end"),
                    "pickup_zone", "zone_name", "borough",
                    "trips", F.round("fare_sum", 2).alias("fare_sum"),
                    F.round("avg_fare", 2).alias("avg_fare"),
                    F.round("avg_distance", 2).alias("avg_distance")))

# Seconds in a window, to convert "trips per window" into "trips per minute"
WINDOW_SECONDS = int(args.window.split()[0])


def append_local_csv(name, rows, columns):
    """Append rows to streaming/results/<name>.csv (header written once)."""
    os.makedirs(args.local_out, exist_ok=True)
    path = os.path.join(args.local_out, name + ".csv")
    new_file = not os.path.exists(path)
    with open(path, "a", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        if new_file:
            writer.writerow(columns)
        for r in rows:
            writer.writerow([r[c] for c in columns])


# ---------------------------------------------------------------------------
# 4. Sink: foreachBatch gives us each micro-batch result as a normal
#    (static) DataFrame, so we can use the full DataFrame API on it and
#    write it to several destinations.
# ---------------------------------------------------------------------------
def process_batch(batch_df, batch_id):
    if batch_df.rdd.isEmpty():  # no window closed during this micro-batch
        return
    batch_df = batch_df.cache()

    # 4a. Global metrics per window (sum over the zones)
    per_window = (batch_df.groupBy("window_start", "window_end")
                  .agg(F.sum("trips").alias("trips"),
                       F.sum("fare_sum").alias("fare_sum"))
                  .withColumn("trips_per_minute", F.col("trips") * 60.0 / WINDOW_SECONDS)
                  .withColumn("avg_fare", F.round(F.col("fare_sum") / F.col("trips"), 2))
                  .orderBy("window_start"))

    # 4b. Top 3 zones of each window: rank zones by number of trips
    rank_spec = Window.partitionBy("window_start").orderBy(F.desc("trips"), F.desc("fare_sum"))
    top3 = (batch_df.withColumn("rank", F.row_number().over(rank_spec))
            .where(F.col("rank") <= 3)
            .orderBy("window_start", "rank"))

    # --- console ---------------------------------------------------------
    for w in per_window.collect():
        print("\n=== Window {} -> {} ===".format(w.window_start.strftime("%H:%M:%S"),
                                               w.window_end.strftime("%H:%M:%S")))
        print("  trips: {}   trips/minute: {:.0f}   average fare: ${:.2f}".format(
            w.trips, w.trips_per_minute, w.avg_fare))
        print("  top 3 zones:")
        for z in top3.where(F.col("window_start") == w.window_start).collect():
            print("    {}. {:<32} {:>3} trips   avg ${:.2f}".format(
                z["rank"], z.zone_name[:32], z.trips, z.avg_fare))

    # --- HDFS (CSV, one directory per metric, appended at each batch) ----
    per_window.write.mode("append").option("header", True).csv(args.hdfs_out + "/trips_per_window")
    batch_df.write.mode("append").option("header", True).csv(args.hdfs_out + "/fare_by_zone")
    top3.write.mode("append").option("header", True).csv(args.hdfs_out + "/top3_zones")

    # --- local CSV for the charts (small: collect to the driver) ---------
    append_local_csv("trips_per_window",
                     [r.asDict() for r in per_window.collect()],
                     ["window_start", "window_end", "trips", "trips_per_minute", "avg_fare"])
    append_local_csv("fare_by_zone",
                     [r.asDict() for r in batch_df.collect()],
                     ["window_start", "pickup_zone", "zone_name", "borough", "trips", "avg_fare"])
    append_local_csv("top3_zones",
                     [r.asDict() for r in top3.collect()],
                     ["window_start", "rank", "pickup_zone", "zone_name", "trips", "avg_fare"])
    batch_df.unpersist()


query = (per_zone.writeStream
         .outputMode("append")                        # each window emitted once, when final
         .foreachBatch(process_batch)
         # Checkpoint = progress + window state, kept in HDFS. One directory
         # per run: a socket source cannot replay old data, so a run never
         # resumes from a previous checkpoint.
         .option("checkpointLocation",
                 "hdfs://namenode:9000/streaming/checkpoints/run-{}".format(int(time.time())))
         .trigger(processingTime="10 seconds")        # one micro-batch every 10 s
         .start())

print("Streaming query started - reading {}:{}, window = {}".format(args.host, args.port, args.window))
if args.duration > 0:
    query.awaitTermination(args.duration)  # demo mode: stop after N seconds
    query.stop()
else:
    query.awaitTermination()
spark.stop()
