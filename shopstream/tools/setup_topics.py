"""Create the ShopStream topics. Use --reset to start again from zero."""
import argparse
import os
import time

from confluent_kafka import KafkaException
from confluent_kafka.admin import AdminClient, NewTopic

from shopstream.config import BOOTSTRAP, DLQ_TOPIC, ORDERS_DB, ORDERS_TOPIC, SALES_DB

TOPICS = [
    NewTopic(ORDERS_TOPIC, num_partitions=4, replication_factor=3,
             config={"min.insync.replicas": "2"}),
    NewTopic(DLQ_TOPIC, num_partitions=3, replication_factor=3,
             config={"min.insync.replicas": "2"}),
]

parser = argparse.ArgumentParser(description="Create the ShopStream topics")
parser.add_argument("--reset", action="store_true",
                    help="delete the topics and the result databases first")
args = parser.parse_args()

admin = AdminClient({"bootstrap.servers": BOOTSTRAP})


def wait_for(futures, what):
    for name, future in futures.items():
        try:
            future.result()
            print(f"{what}: {name}")
        except KafkaException as e:
            print(f"{what} failed for {name}: {e.args[0].str()}")
            raise


if args.reset:
    existing = set(admin.list_topics(timeout=10).topics)
    to_delete = [t.topic for t in TOPICS if t.topic in existing]
    if to_delete:
        wait_for(admin.delete_topics(to_delete, operation_timeout=30), "deleted")
        time.sleep(3)  # give the brokers a moment to finish the delete
    for path in (ORDERS_DB, SALES_DB):
        for suffix in ("", "-wal", "-shm"):
            if os.path.exists(path + suffix):
                os.remove(path + suffix)
                print(f"removed file: {path + suffix}")

existing = set(admin.list_topics(timeout=10).topics)
missing = [t for t in TOPICS if t.topic not in existing]
for t in TOPICS:
    if t.topic in existing:
        print(f"already exists: {t.topic}")
if missing:
    for attempt in range(5):
        try:
            wait_for(admin.create_topics(missing), "created")
            break
        except KafkaException:
            # After a delete, the name can be busy for a few seconds. Try again.
            time.sleep(3)
    else:
        raise SystemExit("Could not create the topics. Check that all 3 brokers are running.")
