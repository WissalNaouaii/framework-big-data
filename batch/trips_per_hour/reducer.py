#!/usr/bin/env python3
"""
Job 1 - Trips per hour of day  |  REDUCER (also used as COMBINER)

Input (stdin): the mapper output, *sorted by key* by the shuffle & sort phase.
All the lines of a given hour are therefore consecutive:

    00\t1
    00\t1
    00\t1
    01\t1
    ...

Output (stdout): one line per hour with the total number of trips:

    <pickup_hour>\t<trip_count>      e.g.  "00\t79094"

Why it can also be the COMBINER: a sum is associative and commutative,
and the output format (hour, count) is the same as the input format
(hour, 1). Hadoop can therefore run this script on the map side first
("00\t1" x 30 000 -> "00\t30000"), which shrinks the data sent over the
network during the shuffle, then run it again on the reduce side to add up
the partial counts coming from the 3 map tasks.

Algorithm: classic "streaming" reducer - keep a running total for the
current key and print it when the key changes (memory use: O(1)).
"""

import sys

current_hour = None  # key we are currently summing
current_count = 0    # running total for current_hour

for line in sys.stdin:
    line = line.strip()
    if not line:
        continue

    hour, count = line.split("\t", 1)
    try:
        count = int(count)
    except ValueError:
        continue  # ignore a corrupted value

    if hour == current_hour:
        # Same key as the previous line: keep accumulating
        current_count += count
    else:
        # New key: flush the previous key (if any), then restart the total
        if current_hour is not None:
            print(current_hour + "\t" + str(current_count))
        current_hour = hour
        current_count = count

# Do not forget the very last key (no "key change" after it)
if current_hour is not None:
    print(current_hour + "\t" + str(current_count))
