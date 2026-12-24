from confluent_kafka import Producer
from datetime import datetime, timezone
import json
from collections import Counter
from config import BOOTSTRAP, ORDERS_TOPIC, ZONES

import argparse
import sys
import time
import os

HERE = os.path.dirname(os.path.abspath(__file__))

producer_config = {
    # default
    "socket.timeout.ms": 60000,
    "request.timeout.ms": 30000,
    "retry.backoff.ms": 100,
    "message.timeout.ms": 300000,

    "bootstrap.servers": BOOTSTRAP,

    # define parameters following the requirements
    "acks": "all",
    "linger.ms": 500,
    "batch.size": 10000,
    "compression.type": "snappy",
    "enable.idempotence": True,
}

delivered_per_partition = Counter()
failed_count = 0

def parse_args():
    parser = argparse.ArgumentParser(description="Send events to shop.orders")
    parser.add_argument("--rate", type=float, default=0, help="messages per second (0 = as fast as possible)")
    parser.add_argument("--limit", type=int, default=0, help="stop after N messages (0 = send the whole file)")
    return parser.parse_args()

def send(producer, kwargs):
    while True:
        try:
            producer.produce(**kwargs)
            return 
        except BufferError:
            print("Local queue full, waiting...")
            producer.poll(1)

def delivery_report(err, msg):
    global failed_count

    if err is not None:
        failed_count += 1
        print(f"Delivery failed for key={msg.key()}: {err}")
        print(f"Failed deliveries: {failed_count}")
    else:
        delivered_per_partition[msg.partition()] += 1
        key = msg.key().decode('utf-8') if msg.key() is not None else None
        try:
            zone = json.loads(msg.value()).get("zone")
        except (ValueError, AttributeError):
            zone = None

        print(
            f"Delivered to {msg.topic()} "
            f"Delivery Zone: {zone} "
            f"[partition {msg.partition()}] "
            f"offset {msg.offset()} "
            f"key={key}"
        )

def main(path, client_id):
    args = parse_args()
    producer = Producer({**producer_config, "client.id": client_id})
    sent = 0

    with open(os.path.join(HERE, path), "r", encoding="utf-8") as f:
        for line in f:
            if args.limit and sent >= args.limit:
                break

            line = line.strip()
            try:
                event = json.loads(line)
            except json.JSONDecodeError:
                event = None

            if isinstance(event, dict):
                if "event_time" not in event:
                    event["event_time"] = datetime.now(timezone.utc).isoformat()

                kwargs = {
                    "topic": ORDERS_TOPIC,
                    "value": json.dumps(event).encode("utf-8"),
                    "key": event.get("order_id"),
                    "on_delivery": delivery_report,
                }

                zone = event.get("zone")
                if zone in ZONES:
                    kwargs["partition"] = ZONES.index(zone)
            else:
                kwargs = {
                    "topic": ORDERS_TOPIC,
                    "value": line.encode("utf-8"),
                    "on_delivery": delivery_report,
                }

            send(producer, kwargs)  # A10: retries on BufferError
            sent += 1
            producer.poll(0)

            if args.rate > 0:  # A12: --rate
                time.sleep(1 / args.rate)

    # A11 + A9 summary
    remaining = producer.flush(30)
    print(f"\nSent: {sent}  Delivered per partition: {dict(sorted(delivered_per_partition.items()))}")
    print(f"Failed: {failed_count}  Still in queue: {remaining}")
    if failed_count or remaining:
        sys.exit(1)