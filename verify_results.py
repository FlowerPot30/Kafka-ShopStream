"""Check your results against the expected numbers. Run it after your consumers have caught up."""
import json
import os
import sqlite3
import sys
from collections import Counter

from confluent_kafka import Consumer, KafkaError, TopicPartition

from config import BOOTSTRAP, DLQ_TOPIC, ORDERS_DB, SALES_DB, ZONES

HERE = os.path.dirname(os.path.abspath(__file__))
expected = json.load(open(os.path.join(HERE, "data", "expected_results.json")))

results = []


def check(name, actual, wanted):
    ok = actual == wanted
    results.append(ok)
    mark = "PASS" if ok else "FAIL"
    print(f"  [{mark}] {name}")
    if not ok:
        print(f"         expected: {wanted}")
        print(f"         found:    {actual}")


def open_db(path):
    if not os.path.exists(path):
        print(f"  [FAIL] {path} not found. Did you run the program that creates it?")
        results.append(False)
        return None
    return sqlite3.connect(path)


print("1. orders.db  (made by the Order Loader)")
db = open_db(ORDERS_DB)
if db:
    check("number of orders", db.execute("SELECT COUNT(*) FROM orders").fetchone()[0],
          expected["orders_in_database"])
    by_zone = {z: (n, r) for z, n, r in db.execute(
        "SELECT zone, COUNT(*), SUM(amount) FROM orders GROUP BY zone")}
    check("orders and amount per zone", by_zone,
          {z: (v["orders"], v["revenue"]) for z, v in expected["by_zone"].items()})
    statuses = dict(db.execute("SELECT status, COUNT(*) FROM orders GROUP BY status ORDER BY status"))
    check("orders per status", statuses, expected["status_counts"])

print("\n2. sales.db  (made by the Sales Aggregator)")
db = open_db(SALES_DB)
if db:
    sales = {z: (n, r) for z, n, r in db.execute(
        "SELECT zone, SUM(orders), SUM(revenue) FROM sales_by_minute GROUP BY zone")}
    check("orders and revenue per zone", sales,
          {z: (v["orders"], v["revenue"]) for z, v in expected["by_zone"].items()})

print("\n3. Dead-letter topic  (bad messages)")
consumer = Consumer({
    "bootstrap.servers": BOOTSTRAP,
    "group.id": "verify-reader",
    "enable.auto.commit": False,
    "enable.partition.eof": True,
})
try:
    partitions = consumer.list_topics(DLQ_TOPIC, timeout=10).topics[DLQ_TOPIC].partitions
    consumer.assign([TopicPartition(DLQ_TOPIC, p, 0) for p in partitions])
    reasons, finished, sources = Counter(), set(), set()
    total = 0
    while len(finished) < len(partitions):
        msg = consumer.poll(2.0)
        if msg is None:
            continue
        if msg.error():
            if msg.error().code() == KafkaError._PARTITION_EOF:
                finished.add(msg.partition())
            continue
        headers = dict(msg.headers() or [])
        # The same bad message may be copied twice if a loader crashed. Count each source once.
        source = (headers.get("source") or ("%s-%s" % (msg.partition(), msg.offset())).encode()).decode()
        if source in sources:
            continue
        sources.add(source)
        total += 1
        reasons[(headers.get("error") or b"?").decode()] += 1
finally:
    consumer.close()
check("number of messages in the DLQ", total, expected["messages_in_dlq"])
if reasons:
    print("  reasons found:", dict(reasons))

print()
if all(results):
    print("ALL CHECKS PASSED. Well done!")
else:
    print(f"{results.count(False)} check(s) failed. Read the messages above and try again.")
    sys.exit(1)
