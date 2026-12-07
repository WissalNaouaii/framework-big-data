#!/usr/bin/env python3
"""
Job 3 - Total revenue by pickup zone  |  MAPPER

Business question: which neighbourhoods of New York generate the most taxi
revenue? (useful e.g. to position drivers or plan taxi ranks)

Input (stdin): one CSV line per taxi trip (see trips_per_hour/mapper.py).
Columns read:
    col 7  = PULocationID  (TLC pickup zone, 1..265)
    col 10 = fare_amount   (metered fare in USD)

Output (stdout): one line per valid trip:

    <PULocationID>\t1\t<fare_amount>        e.g.  "161\t1\t17.70"

  - key    = pickup zone id
  - values = (trip count = 1, revenue = fare). Carrying the count as well
             gives us, for free, the number of trips and the average fare
             per zone in the final result.

Same cleaning rule as job 2: fare_amount <= 0 (refunds) is skipped.
"""

import sys

PU_LOCATION_COL = 7
FARE_AMOUNT_COL = 10

for line in sys.stdin:
    line = line.strip()
    if not line or line.startswith("VendorID"):  # empty line or CSV header
        continue

    fields = line.split(",")
    if len(fields) < 19:
        continue

    zone = fields[PU_LOCATION_COL]
    try:
        fare = float(fields[FARE_AMOUNT_COL])
    except ValueError:
        continue
    if fare <= 0 or not zone.isdigit():
        continue

    print(zone + "\t1\t" + "{:.2f}".format(fare))
