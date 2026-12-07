#!/usr/bin/env python3
"""
Job 2 - Average fare by payment type  |  MAPPER

Business question: do customers who pay by card take more expensive trips
than those who pay cash? What do "no charge" and "dispute" trips look like?

Input (stdin): one CSV line per taxi trip (see trips_per_hour/mapper.py).
Columns read:
    col 9  = payment_type  (0 unknown/flex, 1 card, 2 cash, 3 no charge, 4 dispute)
    col 10 = fare_amount   (metered fare in USD, without tips/taxes/tolls)

Output (stdout): one line per *valid* trip:

    <payment_type>\t1\t<fare_amount>        e.g.  "1\t1\t17.70"

  - key    = payment type code
  - values = a (count, sum) pair. We emit "1 trip, fare X" instead of just
             "X" because an AVERAGE cannot be combined directly:
             avg(avg(a,b), c) != avg(a,b,c). But (count, sum) pairs CAN be
             added up in any order, so a combiner can pre-aggregate them,
             and the reducer computes sum / count only at the very end.

Cleaning rule: refunds and voided trips have fare_amount <= 0; they are not
real prices, so we skip them (otherwise the "dispute" average would be
pulled down by negative amounts).
"""

import sys

PAYMENT_TYPE_COL = 9
FARE_AMOUNT_COL = 10

for line in sys.stdin:
    line = line.strip()
    if not line or line.startswith("VendorID"):  # empty line or CSV header
        continue

    fields = line.split(",")
    if len(fields) < 19:
        continue

    payment_type = fields[PAYMENT_TYPE_COL]
    try:
        fare = float(fields[FARE_AMOUNT_COL])
    except ValueError:
        continue

    if fare <= 0:  # refund / voided trip: not a real price
        continue

    # key \t count \t sum   (fare printed with 2 decimals = cents)
    print(payment_type + "\t1\t" + "{:.2f}".format(fare))
