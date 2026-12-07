#!/usr/bin/env python3
"""
Job 1 - Trips per hour of day  |  MAPPER

Business question: at what time of day do New Yorkers take the most yellow taxis?

Input (stdin): one CSV line per taxi trip, as stored in HDFS
(/data/taxi/taxi_sample.csv). Hadoop Streaming gives each map task one
input split (= one 128 MB HDFS block), line by line.

    VendorID,tpep_pickup_datetime,tpep_dropoff_datetime,passenger_count,...
    2,2024-01-01 00:57:55,2024-01-01 01:17:43,1,1.72,1,N,186,79,2,17.7,...
    ^ col 0  ^ col 1 = pickup datetime  "YYYY-MM-DD HH:MM:SS"

Output (stdout): one key/value pair per trip, separated by a TAB:

    <pickup_hour>\t1          e.g.  "00\t1"

  - key   = pickup hour on 2 digits ("00".."23"). Two digits so that the
            alphabetical sort done by the shuffle phase is also the
            chronological order (otherwise "10" would come before "2").
  - value = 1, i.e. "I saw one trip at this hour". The reducer sums them.

Note: written for Python 3.5 (the version available in the Hadoop
containers), so no f-strings.
"""

import sys

PICKUP_DATETIME_COL = 1  # index of tpep_pickup_datetime in the CSV line

for line in sys.stdin:
    line = line.strip()

    # Skip empty lines and the CSV header (it is in the first block only,
    # but every mapper checks: a mapper does not know which block it reads).
    if not line or line.startswith("VendorID"):
        continue

    fields = line.split(",")
    if len(fields) < 19:  # malformed / truncated line: ignore it
        continue

    pickup = fields[PICKUP_DATETIME_COL]  # "2024-01-01 00:57:55"
    # Characters 11-12 are the hour: "2024-01-01 00:57:55"[11:13] == "00"
    hour = pickup[11:13]
    if len(hour) != 2 or not hour.isdigit():
        continue

    # Emit key <TAB> value
    print(hour + "\t1")
