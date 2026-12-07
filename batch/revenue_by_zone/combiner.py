#!/usr/bin/env python3
"""
Job 3 - Total revenue by pickup zone  |  COMBINER

Map-side pre-aggregation. Input and output have the same format:

    <PULocationID>\t<trip_count>\t<revenue>

Each map task (one per 128 MB HDFS block) thus sends at most ~260 lines
(one per zone) to the reducer instead of ~1 million.
"""

import sys

current_key = None
current_count = 0
current_sum = 0.0


def flush(key, count, total):
    print(key + "\t" + str(count) + "\t" + "{:.2f}".format(total))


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
            flush(current_key, current_count, current_sum)
        current_key, current_count, current_sum = key, count, total

if current_key is not None:
    flush(current_key, current_count, current_sum)
