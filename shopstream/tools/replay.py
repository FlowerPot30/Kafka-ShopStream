import argparse 
import os
import sqlite3
from datetime import datetime, timezone

from confluent_kafka import Consumer, KafkaError, KafkaException, TopicPartition

from shopstream.config import BOOTSTRAP, ORDERS_TOPIC, SALES_DB, ZONES
from shopstream.consumers.sales_aggregator import minute_of
from shopstream.validation import validate

TIME_FORMAT = "%Y-%m-%d %H:%M"

def parse_args():
    parser = argparse.ArgumentParser(description="Rebuild sales for a time window from kafka")
    parser.add_argument("--from", dest="start", required=True, help='UTC start, included. Example: "2026-11-06 14:05"')
    parser.add_argument("--to", dest="end", required=True, help='UTC end, NOT included. Example: "2026-11-06 14:10"')
    args = parser.parse_args()

    try:
        start = datetime.strptime(args.start, TIME_FORMAT).replace(tzinfo=timezone.utc)
        end = datetime.strptime(args.end, TIME_FORMAT).replace(tzinfo=timezone.utc)
    except ValueError:
        parser.error('times must look like "2026-11-06 14:05 (UTC)"')

    if start >= end:
        parser.error('--from must be before --to')
    return start, end

def to_ms(dt):
    return int(dt.timestamp() * 1000)

def replay(from_ms, to_ms):
    consumer = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": "replay-tool",
        "enable.auto.commit": False,
        "enable.partition.eof": True,
    })

    totals = {zone: (0, 0) for zone in ZONES}
    seen = set()

    try:
        partitions = consumer.list_topics(ORDERS_TOPIC, timeout=10).topics[ORDERS_TOPIC].partitions
        wanted = [TopicPartition(ORDERS_TOPIC, p, from_ms) for p in partitions]
        starts = consumer.offsets_for_times(wanted, timeout=10)
        to_read = [tp for tp in starts if tp.offset >= 0]
        if not to_read:
            return totals

        consumer.assign(to_read)
        active = {tp.partition for tp in to_read}
        while active:
            msg = consumer.poll(1)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    active.discard(msg.partition())
                    continue
                raise KafkaException(msg.error())
            if msg.partition() not in active:
                continue

            _ts_type, ts = msg.timestamp()
            if ts >= to_ms:
                active.discard(msg.partition())
                continue
            if ts < from_ms:
                continue

            event, error = validate(msg.value())
            if error or event["event_type"] != "ORDER_CREATED" or event["event_id"] in seen:
                continue
            seen.add(event["event_id"])
            n, r = totals[event["zone"]]
            totals[event["zone"]] = (n + 1, r + event["amount"])
        return totals
    finally:
        consumer.close()


def from_sales_db(start_text, end_text):
    """D5: the Sales Aggregator's numbers for the same window."""
    conn = sqlite3.connect(SALES_DB)
    try:
        rows = conn.execute(
            "SELECT zone, SUM(orders), SUM(revenue) FROM sales_by_minute "
            "WHERE minute >= ? AND minute < ? GROUP BY zone",
            (start_text, end_text)).fetchall()
    finally:
        conn.close()
    found = {zone: (0, 0) for zone in ZONES}
    for zone, n, r in rows:
        found[zone] = (n, r)
    return found


def print_table(title, totals):
    print(f"\n{title}")
    print(f"{'ZONE':<8}{'ORDERS':>8}{'REVENUE':>12}")
    for zone in ZONES:
        n, r = totals[zone]
        print(f"{zone:<8}{n:>8}{r:>12}")
    print(f"{'TOTAL':<8}{sum(n for n, _ in totals.values()):>8}"
          f"{sum(r for _, r in totals.values()):>12}")


def main():
    start, end = parse_args()
    start_text, end_text = start.strftime(TIME_FORMAT), end.strftime(TIME_FORMAT)
    print(f"Replaying {ORDERS_TOPIC} from {start_text} (included) to {end_text} (not included), UTC")

    replayed = replay(to_ms(start), to_ms(end))
    print_table("Replay (from Kafka)", replayed)

    # D5
    if not os.path.exists(SALES_DB):
        print(f"\n{SALES_DB} not found, nothing to compare with.")
        return
    stored = from_sales_db(start_text, end_text)
    print_table(f"Sales Aggregator ({SALES_DB})", stored)
    print("\nMATCH" if replayed == stored else "\nDIFFERENT")


if __name__ == "__main__":
    main()