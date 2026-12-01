"""Generate small, deterministic, deliberately dirty sample datasets (no downloads needed)."""
import csv
import json
import random
from datetime import datetime, timedelta
from pathlib import Path

OUT = Path(__file__).resolve().parent.parent / "data" / "sample"
random.seed(42)


def trips(n=2000):
    rows, start = [], datetime(2025, 1, 1)
    for i in range(n):
        t = start + timedelta(minutes=random.randint(0, 60 * 24 * 60))
        dist = round(random.uniform(0.3, 18), 2)
        rows.append({
            "trip_id": f"T{i:06d}",
            "vendor": random.choice(["V1", "V2", "V3"]),
            "pickup_datetime": t.strftime("%Y-%m-%d %H:%M:%S"),
            "dropoff_datetime": (t + timedelta(minutes=random.randint(3, 70))).strftime("%Y-%m-%d %H:%M:%S"),
            "passenger_count": random.randint(1, 5),
            "trip_distance": dist,
            "fare_amount": round(3 + dist * 2.4 + random.uniform(0, 4), 2),
            "payment_type": random.choice(["card", "cash", "app"]),
        })
    for r in random.sample(rows, 30):   # ~1.5% null fares
        r["fare_amount"] = ""
    for r in random.sample(rows, 20):   # 1% negative fares
        r["fare_amount"] = -abs(float(r["fare_amount"] or 5))
    for r in random.sample(rows, 20):   # 1% malformed timestamps
        r["pickup_datetime"] = "not-a-date"
    rows += random.sample(rows, 40)     # 2% exact duplicates
    random.shuffle(rows)
    with open(OUT / "trips_sample.csv", "w", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)


def orders(n=1500):
    rows, start = [], datetime(2025, 2, 1)
    for i in range(n):
        rows.append({
            "order_id": f"O{i:06d}",
            "customer_id": f"C{random.randint(1, 400):04d}",
            "order_ts": (start + timedelta(minutes=random.randint(0, 40 * 24 * 60))).strftime("%Y-%m-%dT%H:%M:%S"),
            "amount": round(random.uniform(5, 500), 2),
            "status": random.choice(["placed", "shipped", "delivered", "cancelled"]),
            "country": random.choice(["IN", "US", "DE", "SG"]),
        })
    for r in random.sample(rows, 25):
        r["amount"] = -1 * r["amount"]
    for r in random.sample(rows, 15):
        r["customer_id"] = None
    rows += random.sample(rows, 30)
    random.shuffle(rows)
    with open(OUT / "orders_sample.jsonl", "w") as fh:
        for r in rows:
            fh.write(json.dumps(r) + "\n")


if __name__ == "__main__":
    OUT.mkdir(parents=True, exist_ok=True)
    trips()
    orders()
    print("wrote", OUT)
