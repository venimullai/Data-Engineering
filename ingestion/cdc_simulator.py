"""
Challenge 3 — The Intake: CDC Stream Simulator
Simulates Change Data Capture from POS system.

In production this would be Debezium → Kafka → Bronze.
Here we simulate: a continuous stream of INSERT/UPDATE/DELETE events
written to a JSONL file (one event per line, append-only), which the
consumer tails and processes into Bronze.

Run producer in one terminal: python ingestion/cdc_simulator.py produce
Run consumer in another:      python ingestion/cdc_simulator.py consume
"""

import os
import sys
import json
import time
import random
import hashlib
import signal
import threading
from datetime import datetime, timezone
from faker import Faker

BASE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CDC_STREAM_PATH = os.path.join(BASE, "data", "sources", "pos", "cdc_stream.jsonl")
BRONZE_CDC_PATH = os.path.join(BASE, "data", "lake", "bronze", "pos_cdc")

fake = Faker()
Faker.seed(99)
os.makedirs(BRONZE_CDC_PATH, exist_ok=True)
_running = True


def signal_handler(sig, frame):
    global _running
    print("\n[CDC] Shutdown signal received")
    _running = False

signal.signal(signal.SIGINT, signal_handler)


# ─── PRODUCER ────────────────────────────────────────────────────────────────

def produce_cdc_events(num_events: int = 200, interval_ms: int = 50):
    """
    Emit simulated CDC events to the JSONL stream file.
    Each event: op (INSERT/UPDATE/DELETE), before/after row state, lsn.
    """
    global _running
    print(f"[CDC Producer] Writing events to {CDC_STREAM_PATH}")
    lsn = 1000

    with open(CDC_STREAM_PATH, "a", encoding="utf-8") as f:
        for i in range(num_events):
            if not _running:
                break

            op = random.choices(["INSERT", "UPDATE", "DELETE"], weights=[60, 30, 10])[0]
            cust_id = f"POS{random.randint(1001, 1200):05d}"

            before = None
            after = None

            if op == "INSERT":
                after = {
                    "cust_id": cust_id,
                    "fname": fake.first_name(),
                    "lname": fake.last_name(),
                    "phone": fake.phone_number(),
                    "dob": fake.date_of_birth(minimum_age=18).strftime("%m/%d/%Y"),
                    "store_id": random.randint(1, 50),
                    "last_purchase_date": datetime.utcnow().strftime("%m/%d/%Y"),
                    "total_spend_cents": random.randint(100, 50000),
                    "loyalty_flag": random.choice(["Y", "N"]),
                }
            elif op == "UPDATE":
                before = {"cust_id": cust_id, "total_spend_cents": random.randint(100, 20000)}
                after = {**before, "total_spend_cents": before["total_spend_cents"] + random.randint(100, 5000),
                         "last_purchase_date": datetime.utcnow().strftime("%m/%d/%Y")}
            else:  # DELETE
                before = {"cust_id": cust_id}

            event = {
                "op": op,
                "lsn": lsn,
                "ts_ms": int(datetime.now(timezone.utc).timestamp() * 1000),
                "source": {"db": "fabrikam_pos", "table": "customers"},
                "before": before,
                "after": after,
            }
            f.write(json.dumps(event) + "\n")
            f.flush()
            lsn += 1
            time.sleep(interval_ms / 1000)

    print(f"[CDC Producer] Emitted {lsn - 1000} events")


# ─── CONSUMER ────────────────────────────────────────────────────────────────

def consume_cdc_events():
    """
    Tail the CDC JSONL stream and write events to Bronze layer.
    Processes batches every 2 seconds.
    """
    global _running
    print(f"[CDC Consumer] Tailing {CDC_STREAM_PATH}")
    print("[CDC Consumer] Press Ctrl+C to stop\n")

    if not os.path.exists(CDC_STREAM_PATH):
        open(CDC_STREAM_PATH, "w").close()

    batch = []
    batch_num = 0
    last_flush = time.time()

    with open(CDC_STREAM_PATH, "r", encoding="utf-8") as f:
        while _running:
            line = f.readline()
            if line:
                try:
                    event = json.loads(line.strip())
                    event["_ingested_at"] = datetime.now(timezone.utc).isoformat()
                    batch.append(event)
                except json.JSONDecodeError:
                    continue

            # Flush batch every 2 seconds or every 50 events
            now = time.time()
            if batch and (len(batch) >= 50 or now - last_flush >= 2.0):
                batch_num += 1
                out = os.path.join(BRONZE_CDC_PATH, f"batch_{batch_num:06d}.jsonl")
                with open(out, "w") as bf:
                    for evt in batch:
                        bf.write(json.dumps(evt) + "\n")
                print(f"[CDC Consumer] Batch {batch_num}: wrote {len(batch)} events → {out}")
                batch = []
                last_flush = now
            elif not line:
                time.sleep(0.1)

    if batch:
        batch_num += 1
        out = os.path.join(BRONZE_CDC_PATH, f"batch_{batch_num:06d}.jsonl")
        with open(out, "w") as bf:
            for evt in batch:
                bf.write(json.dumps(evt) + "\n")
        print(f"[CDC Consumer] Final batch {batch_num}: {len(batch)} events → {out}")

    print(f"[CDC Consumer] Stopped. Total batches: {batch_num}")


if __name__ == "__main__":
    mode = sys.argv[1] if len(sys.argv) > 1 else "demo"

    if mode == "produce":
        n = int(sys.argv[2]) if len(sys.argv) > 2 else 200
        produce_cdc_events(num_events=n)
    elif mode == "consume":
        consume_cdc_events()
    elif mode == "demo":
        # Run both in threads for demo
        print("[CDC Demo] Running producer + consumer together for 5 seconds...\n")
        producer_thread = threading.Thread(target=produce_cdc_events, kwargs={"num_events": 100, "interval_ms": 30})
        consumer_thread = threading.Thread(target=consume_cdc_events, daemon=True)
        consumer_thread.start()
        time.sleep(0.2)
        producer_thread.start()
        producer_thread.join()
        time.sleep(2.5)
        _running = False
        print("\n[CDC Demo] Complete. Check data/lake/bronze/pos_cdc/")
    else:
        print("Usage: python cdc_simulator.py [produce|consume|demo]")
