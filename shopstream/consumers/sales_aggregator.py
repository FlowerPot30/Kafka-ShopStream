import sqlite3
from datetime import datetime, timezone

from confluent_kafka import Consumer, KafkaException, TopicPartition

from shopstream.config import BOOTSTRAP, ORDERS_TOPIC, SALES_DB, ZONES
from shopstream.validation import validate

GROUP_ID = "sales-aggregator"

consumer_config = {
    "bootstrap.servers": BOOTSTRAP,
    "group.id": GROUP_ID,
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,
    "partition.assignment.strategy": "cooperative-sticky",
}

processed_offsets = {}

def open_db():
    conn = sqlite3.connect(SALES_DB)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS sales_by_minute (
            zone TEXT,
            minute TEXT,
            orders INTEGER,
            revenue INTEGER,
            PRIMARY KEY (zone, minute)
        )
    """)
    conn.execute("CREATE TABLE IF NOT EXISTS processed_events (event_id TEXT PRIMARY KEY)")
    conn.commit()
    return conn

def minute_of(msg):
    _ts_type, ts_ms = msg.timestamp()
    return datetime.fromtimestamp(ts_ms / 1000, tz=timezone.utc).strftime("%Y-%m-%d %H:%M")

def add_sale(conn, event, minute):
    with conn:
        try:
            conn.execute("INSERT INTO processed_events (event_id) VALUES (?)", (event["event_id"],))
        except sqlite3.IntegrityError:
            return False
        conn.execute("""
            INSERT INTO sales_by_minute (zone, minute, orders, revenue)
            VALUES (?, ?, 1, ?)
            ON CONFLICT (zone, minute) DO UPDATE SET
                orders = orders + 1,
                revenue = revenue + excluded.revenue
        """, (event["zone"], minute, event["amount"]))
    return True

def print_summary(conn):
    rows = dict((z, (n, r)) for z, n, r in conn.execute(
        "SELECT zone, SUM(orders), SUM(revenue) FROM sales_by_minute GROUP BY zone"
    ))
    print(f"\n{'ZONE': <8}{'ORDERS':>8}{'REVENUE':>12}")
    total_n = total_r = 0
    for zone in ZONES:
        n, r = rows.get(zone, (0, 0))
        total_n += n
        total_r += r
        print(f"{zone:<8}{n:>8}{r:>12}")
    print(f"{'TOTAL':<8}{total_n:>8}{total_r:>12}")

def on_assign(consumer, partitions):
    print(f"Assigned: {[p.partition for p in partitions]}")

def on_revoke(consumer, partitions):
    print(f"Revoked: {[p.partition for p in partitions]}")
    to_commit = [TopicPartition(p.topic, p.partition, processed_offsets[p.partition])
                for p in partitions if p.partition in processed_offsets]
    if to_commit:
        try:
            consumer.commit(offsets=to_commit, asynchronous=False)
        except KafkaException as e:
            print(f"Commit on revoke failed: {e}")
    for p in partitions:
        processed_offsets.pop(p.partition, None)

def main():
    conn = open_db()
    consumer = Consumer(consumer_config)
    consumer.subscribe([ORDERS_TOPIC], on_assign=on_assign, on_revoke=on_revoke)

    counted = duplicates = skipped = 0
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().fatal():
                    print(f"Fatal consumer error, stopping: {msg.error()}")
                    break
                print(f"Consumer error (non-fatal): {msg.error()}")
                continue

            where = f"[p{msg.partition()} o{msg.offset()}]"
            event, error = validate(msg.value())

            if error or event["event_type"] != "ORDER_CREATED":
                skipped += 1
            else:
                minute = minute_of(msg)
                if add_sale(conn, event, minute):
                    counted += 1
                    print(f"{where} {minute} {event['zone']:<5} +{event['amount']}")
                else:
                    duplicates += 1
                    print(f"{where} DUPLICATE {event['event_id']} (skipped)")

            try:
                consumer.commit(message=msg, asynchronous=False)
            except KafkaException as e:
                print(f"{where} commit failed: {e}")
            processed_offsets[msg.partition()] = msg.offset() + 1

    except KeyboardInterrupt:
        print("\nStopping consumer...")
    finally:
        consumer.close()
        print(f"Done. counted={counted} duplicates={duplicates} skipped={skipped}")
        print_summary(conn)
        conn.close()


if __name__ == "__main__":
    main()