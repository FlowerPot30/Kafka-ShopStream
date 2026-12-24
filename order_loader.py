from confluent_kafka import Consumer, KafkaException, Producer, TopicPartition
from config import BOOTSTRAP, ORDERS_TOPIC, ZONES, ORDERS_DB, DLQ_TOPIC
import json
import sqlite3
from datetime import datetime, timezone

GROUP_ID = "order-loader"

EVENT_TYPES = {
    "ORDER_CREATED", 
    "ORDER_PAID",
    "ORDER_SHIPPED",
    "ORDER_DELIVERED",
    "ORDER_CANCELLED"
}

STATUS_RANK = {
    "CREATED": 1,
    "PAID": 2,
    "SHIPPED": 3,
    "DELIVERED": 4,
    "CANCELLED": 5
}

dlq_config = {
    "bootstrap.servers": BOOTSTRAP,
    "client.id": "order-loader-dlq",
    "acks": "all",
    "enable.idempotence": True,
}

processd_offsets = {}

consumer_config = {
    "bootstrap.servers": BOOTSTRAP,
    "group.id": GROUP_ID,
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,
    "partition.assignment.strategy": "cooperative-sticky",
}

def open_db():
    conn = sqlite3.connect(ORDERS_DB)

    conn.execute("""
        CREATE TABLE IF NOT EXISTS orders (
            order_id TEXT PRIMARY KEY,
            zone TEXT,
            customer_id TEXT,
            amount INTEGER,
            status TEXT
        )
    """)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS processed_events (event_id TEXT PRIMARY KEY)
    """)
    conn.commit()
    return conn

def send_to_dlq(producer, msg, reason):
    source = f"{msg.topic()}-{msg.partition()}-{msg.offset()}"
    result = {}

    def on_delivery(err, msg):
        result["err"] = err

    producer.produce(
        DLQ_TOPIC,
        key=msg.key(),
        value=msg.value(),
        headers=[
            ("error", reason),
            ("source", source),
            ("failed_at", datetime.now(timezone.utc).isoformat())
        ],
        on_delivery=on_delivery
    )
    remaining = producer.flush(30)
    if remaining or result.get("err"):
        raise RuntimeError(f"DLQ write failed for {source}: {result.get('err') or 'timeout'}")

def on_revoke(consumer, partitions):
    print(f"Revoked: {[p.partition for p in partitions]}")
    to_commit = [TopicPartition(p.topic, p.partition, processd_offsets[p.partition]) for p in partitions if p.partition in processd_offsets]
    if to_commit:
        try:
            consumer.commit(offsets=to_commit, asynchronous=False)
        except KafkaException as e:
            print(f"Commit on revoke failed: {e}")
    for p in partitions:
        processd_offsets.pop(p.partition, None)

def save_event(conn, event):
    new_status = event["event_type"].removeprefix("ORDER_")

    with conn:
        try:
            conn.execute("INSERT INTO processed_events (event_id) VALUES (?)", (event["event_id"],))
        except sqlite3.IntegrityError:
            return False

        row = conn.execute("SELECT status FROM orders WHERE order_id = ?", (event["order_id"],)).fetchone()

        if row is None:
            conn.execute(
                "INSERT INTO orders (order_id, zone, customer_id, amount, status) "
                "VALUES (?, ?, ?, ?, ?)",
                (event["order_id"], event["zone"], event.get("customer_id"), event.get("amount"), new_status)
            )
            return True

        if event["event_type"] == "ORDER_CREATED":
            conn.execute(
                "UPDATE orders SET customer_id = ?, amount = ? WHERE order_id = ?",
                (event["customer_id"], event["amount"], event["order_id"])
            )

        if STATUS_RANK[new_status] > STATUS_RANK[row[0]]:
            conn.execute("UPDATE orders SET status = ? WHERE order_id = ?",
                        (new_status, event["order_id"]))

        return True 

def validate(raw_bytes):
    if raw_bytes is None:
        return None, "empty message"

    try:
        event = json.loads(raw_bytes)
    except (ValueError, UnicodeDecodeError):
        return None, "not valid JSON"

    if not isinstance(event, dict):
        return None, "not a JSON Object"

    for field in ("event_id", "event_type", "order_id", "zone"):
        if not event.get(field):
            return None, f"missing {field}"

    if event["event_type"] not in EVENT_TYPES:
        return None, f"unknown event_type: {event['event_type']}"

    if event["zone"] not in ZONES:
        return None, f"unknown zone: {event['zone']}"

    if event["event_type"] == "ORDER_CREATED":
        if not event.get("customer_id"):
            return None, "missing customer_id"
        amount = event.get("amount")
        if isinstance(amount, bool) or not isinstance(amount, (int, float)):
            return None, f"amount is not a number: {amount!r}"
        if amount <= 0:
            return None, f"amount must be greater than 0: {amount}"

    return event, None

def on_assign(consumer, partitions):
    print(f"Assigned: {[p.partition for p in partitions]}")

def main():
    conn = open_db()
    dlq_producer = Producer(dlq_config)
    consumer = Consumer(consumer_config)
    consumer.subscribe([ORDERS_TOPIC], on_assign=on_assign, on_revoke=on_revoke)

    saved = duplicates = bad = 0

    try:
        while True:
            msg = consumer.poll(1.0)

            if msg is None:
                continue

            if msg.error():
                if msg.error().fatal():
                    print(f"Fatal Consumer error, stopping: {msg.error()}")
                    break
                print(f"Consumer error (non-fatal): {msg.error()}")
                continue

            event, error = validate(msg.value())
            where = f"[p{msg.partition()} o{msg.offset()}]"

            if error:
                send_to_dlq(dlq_producer, msg, error)
                bad += 1
                print(f"{where} BAD {error}")
            elif save_event(conn, event):
                saved += 1
                print(f"{where} SAVED {event['event_id']} {event['event_type']} {event['order_id']}")
            else:
                duplicates += 1
                print(f"{where} DUPLICATE {event['event_id']} (skipped)")

            try: 
                consumer.commit(message=msg, asynchronous=False)
            except KafkaException as e:
                print(f"{where} commit failed: {e}")

            processd_offsets[msg.partition()] = msg.offset() + 1

    except KeyboardInterrupt:
        print("\n Stopping Consumer...")

    finally:
        dlq_producer.flush(30)
        consumer.close()
        conn.close()
        print(f"Done. saved={saved} duplicates={duplicates} bad={bad}")

if __name__ == "__main__":
    main()