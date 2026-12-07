#!/usr/bin/env python3
"""
Job 2 - Average fare by payment type  |  REDUCER

Input (stdin, sorted by key): partial (count, sum) pairs produced by the
mappers or, more often, already pre-aggregated by the combiners:

    1\t1302511\t23455012.40      <- from map task 1
    1\t1015820\t18301133.10      <- from map task 2
    2\t...

Output (stdout): one line per payment type:

    <payment_type>\t<label>\t<trip_count>\t<total_fare>\t<average_fare>
    e.g. "1\tCarte bancaire\t2311960\t42051234.50\t18.19"

The average is computed only here, once all partial sums are known:
    average = total_sum / total_count
"""

import sys

# Human-readable labels for the TLC payment_type codes (data dictionary)
LABELS = {
    "0": "Inconnu (Flex Fare)",
    "1": "Carte bancaire",
    "2": "Especes",
    "3": "Sans frais",
    "4": "Litige",
    "5": "Inconnu",
    "6": "Course annulee",
}

current_key = None
current_count = 0
current_sum = 0.0


def emit(key, count, total):
    """Print the final line for one payment type."""
    average = total / count if count else 0.0
    print("\t".join([
        key,
        LABELS.get(key, "Autre"),
        str(count),
        "{:.2f}".format(total),
        "{:.2f}".format(average),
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
