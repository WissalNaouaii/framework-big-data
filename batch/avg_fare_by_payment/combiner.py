#!/usr/bin/env python3
"""
Job 2 - Average fare by payment type  |  COMBINER

The combiner is a "mini-reducer" that Hadoop runs on the MAP side, on the
output of a single map task, before the data crosses the network.

Input  (sorted by key):   <payment_type>\t<count>\t<sum>
Output (same format!):    <payment_type>\t<count>\t<sum>

It adds up the (count, sum) pairs of each key. Because its output has
exactly the same format as its input, Hadoop may run it 0, 1 or several
times without changing the final result - this is the rule every combiner
must respect.

Effect here: a map task reading 128 MB (~1.3 million trips) sends only
~5 lines (one per payment type) to the reducer instead of 1.3 million.
"""

import sys

current_key = None
current_count = 0
current_sum = 0.0


def flush(key, count, total):
    """Print one aggregated (count, sum) line for a key."""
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
