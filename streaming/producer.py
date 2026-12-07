"""
producer.py - Simulated real-time source of NYC taxi trip events.

Why a simulated stream: the Twitter/X API is no longer free, and the NYC TLC
does not publish a live feed. The project subject explicitly allows a
"flux simulé". To stay realistic, the simulator is calibrated on the REAL
batch results of Livrable 2 (MapReduce job 3): it only emits trips from the
20 busiest pickup zones, with each zone's real share of trips and real
average fare.

Protocol: plain TCP socket, one JSON document per line ("JSON Lines"):

    {"timestamp": "2026-12-07 14:03:12", "pickup_zone": 161,
     "zone_name": "Midtown Center", "borough": "Manhattan",
     "fare": 15.5, "trip_distance": 2.3, "passenger_count": 1}

The producer is a TCP *server*: it listens on a port and, as soon as a client
(Spark's socket source) connects, writes events to it until the client
disconnects; then it waits for the next client.

Run (standard library only, Python >= 3.7):
    python streaming/producer.py                 # 127.0.0.1:9999, ~4 events/s
    python streaming/producer.py --rate 10 --port 9999 --host 127.0.0.1
"""

import argparse
import csv
import json
import random
import socket
import time
from datetime import datetime
from pathlib import Path

# Batch result used to calibrate the simulation (MapReduce job 3 output):
#   zone_id \t borough \t zone_name \t trip_count \t revenue \t avg_fare
BATCH_RESULT = Path(__file__).resolve().parent.parent / "batch" / "results" / "revenue_by_zone.tsv"

# Fallback profile if the batch result is not available (values from the
# January 2024 MapReduce run), so the demo always works.
FALLBACK_ZONES = [
    (132, "Queens", "JFK Airport", 145000, 60.0),
    (161, "Manhattan", "Midtown Center", 143000, 16.0),
    (237, "Manhattan", "Upper East Side South", 141000, 12.5),
    (236, "Manhattan", "Upper East Side North", 136000, 13.5),
    (162, "Manhattan", "Midtown East", 106000, 15.5),
    (138, "Queens", "LaGuardia Airport", 89000, 41.0),
    (186, "Manhattan", "Penn Station/Madison Sq West", 104000, 16.5),
    (230, "Manhattan", "Times Sq/Theatre District", 98000, 19.0),
    (142, "Manhattan", "Lincoln Square East", 103000, 14.5),
    (170, "Manhattan", "Murray Hill", 91000, 15.0),
]


def load_zone_profile(top_n=20):
    """Return the top_n zones as (id, borough, name, weight, avg_fare)."""
    if not BATCH_RESULT.exists():
        print("[producer] batch result not found, using fallback profile")
        return FALLBACK_ZONES
    rows = []
    with open(BATCH_RESULT, encoding="utf-8") as f:
        for r in csv.reader(f, delimiter="\t"):
            rows.append((int(r[0]), r[1], r[2], int(r[3]), float(r[5])))
    rows.sort(key=lambda r: r[3], reverse=True)  # busiest zones first
    print("[producer] calibrated on", BATCH_RESULT.name, "- top", top_n, "zones by trip count")
    return rows[:top_n]


def make_event(zones, weights):
    """Draw one realistic trip event."""
    zone_id, borough, name, _count, avg_fare = random.choices(zones, weights=weights, k=1)[0]

    # Fare: normal distribution around the zone's real average fare
    # (std = 35 % of the mean), never below the NYC minimum fare of $3.
    fare = max(3.0, random.gauss(avg_fare, 0.35 * avg_fare))

    # Distance: NYC meter = $3 base + ~$3.50 per mile (+ time) -> invert it,
    # with some noise for traffic.
    distance = max(0.1, (fare - 3.0) / 4.5 * random.uniform(0.8, 1.2))

    # Passengers: same proportions as the dataset (mostly 1)
    passengers = random.choices([1, 2, 3, 4, 5, 6], weights=[75, 15, 4, 2, 2, 2], k=1)[0]

    return {
        "timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "pickup_zone": zone_id,
        "zone_name": name,
        "borough": borough,
        "fare": round(fare, 2),
        "trip_distance": round(distance, 2),
        "passenger_count": passengers,
    }


def serve(host, port, rate):
    zones = load_zone_profile()
    weights = [z[3] for z in zones]  # draw probability proportional to real trip count

    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server.bind((host, port))
    server.listen(1)
    print("[producer] listening on {}:{} - about {} events/s".format(host, port, rate))

    while True:
        conn, addr = server.accept()  # blocks until Spark connects
        print("[producer] client connected:", addr)
        sent = 0
        try:
            while True:
                event = make_event(zones, weights)
                conn.sendall((json.dumps(event) + "\n").encode("utf-8"))
                sent += 1
                if sent % 50 == 0:
                    print("[producer] {} events sent (last: zone {} {} ${})".format(
                        sent, event["pickup_zone"], event["zone_name"], event["fare"]))
                # Exponential inter-arrival times = Poisson process, the
                # classic model for random independent arrivals (taxi calls).
                time.sleep(random.expovariate(rate))
        except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError):
            print("[producer] client disconnected after {} events, waiting for a new one".format(sent))
        finally:
            conn.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Simulated NYC taxi trip stream (JSON lines over TCP)")
    parser.add_argument("--host", default="127.0.0.1",
                        help="interface to listen on; 127.0.0.1 is enough for Docker Desktop (host.docker.internal) and avoids a firewall prompt")
    parser.add_argument("--port", type=int, default=9999)
    parser.add_argument("--rate", type=float, default=4.0, help="average events per second")
    args = parser.parse_args()
    serve(args.host, args.port, args.rate)
