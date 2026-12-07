"""
prepare_dataset.py - Convert the NYC TLC Yellow Taxi parquet file into a CSV
that Hadoop Streaming (MapReduce) can read line by line.

Why: since 2022 the NYC TLC publishes trip records only in Parquet (a binary,
columnar format). Hadoop Streaming feeds mappers with *text lines* on stdin,
so we convert to CSV once, on the host, before uploading to HDFS.

What it does:
  1. Read data/yellow_tripdata_2024-01.parquet with pandas (pyarrow engine).
  2. Keep only trips whose pickup date really is in January 2024
     (the raw file contains a handful of mis-dated records, e.g. 2002 or 2009).
  3. Write data/taxi_sample.csv (comma separated, header on the first line,
     datetimes formatted 'YYYY-MM-DD HH:MM:SS').
  4. Print / save descriptive statistics used in docs/dataset-description.md.

Run (from the repository root, inside the .venv):
    python batch/prepare_dataset.py
"""

import json
from pathlib import Path

import pandas as pd

DATA_DIR = Path("data")
SRC = DATA_DIR / "yellow_tripdata_2024-01.parquet"
DST = DATA_DIR / "taxi_sample.csv"
STATS = Path("docs") / "dataset-stats.json"

# ---------------------------------------------------------------------------
# 1. Load the parquet file
# ---------------------------------------------------------------------------
df = pd.read_parquet(SRC)
raw_rows = len(df)
print(f"Raw rows: {raw_rows:,}")
print(df.dtypes)

# ---------------------------------------------------------------------------
# 2. Keep only January 2024 pickups
# ---------------------------------------------------------------------------
mask = (df["tpep_pickup_datetime"] >= "2024-01-01") & (df["tpep_pickup_datetime"] < "2024-02-01")
df = df[mask]
print(f"Rows after date filter: {len(df):,} (removed {raw_rows - len(df):,})")

# Integer-like columns stored as float because of missing values:
# use pandas' nullable Int64 so the CSV shows "1" and not "1.0".
for col in ["passenger_count", "RatecodeID"]:
    df[col] = df[col].astype("Int64")

# ---------------------------------------------------------------------------
# 3. Write the CSV (header kept: every mapper skips it explicitly)
# ---------------------------------------------------------------------------
df.to_csv(DST, index=False, date_format="%Y-%m-%d %H:%M:%S")
size_mb = DST.stat().st_size / 1024 / 1024
print(f"CSV written: {DST} ({size_mb:.1f} MB)")

# ---------------------------------------------------------------------------
# 4. Descriptive statistics for the documentation
# ---------------------------------------------------------------------------
stats = {
    "raw_rows": raw_rows,
    "rows": len(df),
    "columns": len(df.columns),
    "csv_size_mb": round(size_mb, 1),
    "parquet_size_mb": round(SRC.stat().st_size / 1024 / 1024, 1),
    "pickup_min": str(df["tpep_pickup_datetime"].min()),
    "pickup_max": str(df["tpep_pickup_datetime"].max()),
    "dtypes": {c: str(t) for c, t in df.dtypes.items()},
    "nulls": {c: int(n) for c, n in df.isna().sum().items()},
    "payment_type_counts": {str(k): int(v) for k, v in df["payment_type"].value_counts().sort_index().items()},
    "distinct_pu_zones": int(df["PULocationID"].nunique()),
    "describe": json.loads(
        df[["fare_amount", "trip_distance", "passenger_count", "total_amount", "tip_amount"]]
        .astype(float).describe().round(2).to_json()
    ),
}
STATS.write_text(json.dumps(stats, indent=2), encoding="utf-8")
print(json.dumps(stats, indent=2))
