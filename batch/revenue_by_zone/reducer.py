#!/usr/bin/env python3
"""
Job 3 - Total revenue by pickup zone  |  REDUCER

Input (stdin, sorted by key): (count, revenue) pairs per zone, coming from
the combiners of the 3 map tasks.

Output (stdout): one line per pickup zone:

    <zone_id>\t<borough>\t<zone_name>\t<trip_count>\t<revenue>\t<avg_fare>
    e.g. "132\tQueens\tJFK Airport\t145240\t8786543.20\t60.50"

Zone names come from taxi_zone_lookup.csv, shipped to every reduce task by
Hadoop's DISTRIBUTED CACHE (option `-files` of the streaming command): the
file is copied from HDFS into the task's working directory, so the script
can open it with a simple relative path. This is the standard way to do a
"map-side / reduce-side join" with a small reference table.

Note on ordering: the shuffle sorts keys as TEXT ("10" < "100" < "11"), so
the output is not ordered by revenue; the top-10 ranking is done afterwards
(run_jobs.sh uses `sort`, the report uses pandas).
"""

import csv
import os
import sys

LOOKUP_FILE = "taxi_zone_lookup.csv"  # "LocationID","Borough","Zone","service_zone"


def load_zone_names():
    """Return {zone_id: (borough, zone_name)} from the distributed-cache file."""
    names = {}
    if not os.path.exists(LOOKUP_FILE):  # job run without -files: no names
        return names
    with open(LOOKUP_FILE, encoding="utf-8") as f:
        for row in csv.DictReader(f):
            names[row["LocationID"]] = (row["Borough"], row["Zone"])
    return names


ZONES = load_zone_names()

current_key = None
current_count = 0
current_sum = 0.0


def emit(key, count, total):
    borough, zone = ZONES.get(key, ("Unknown", "Unknown"))
    print("\t".join([
        key, borough, zone, str(count),
        "{:.2f}".format(total),
        "{:.2f}".format(total / count),
    ]))


for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    try:
        key, count, total = line.split("\t")
        count = int(count)
        total = float(total)
    except ValueError:
        continue

    if key == current_key:
        current_count += count
        current_sum += total
    else:
        if current_key is not None:
            emit(current_key, current_count, current_sum)
        current_key, current_count, current_sum = key, count, total

if current_key is not None:
    emit(current_key, current_count, current_sum)
