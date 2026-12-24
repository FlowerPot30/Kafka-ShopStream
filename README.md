# ShopStream: Real-Time Order Pipeline with Apache Kafka

A small streaming pipeline for an online shop's festival sale. Two producer services send order events to Kafka. Two consumer groups read the same events: one keeps the latest status of every order, the other builds live sales per delivery zone. A replay tool rebuilds the numbers for any time window straight from Kafka.

Built with **Python** and the **`confluent-kafka`** client on a **3-broker Kafka cluster** (KRaft, Docker). Results are stored in **SQLite**.

> This is my solution to the ShopStream capstone of the
> [Apache Kafka for Data & AI Engineers](https://scholarnest.in/tutorial/apache-kafka-for-data-ai-engineers-tutorial/scope-and-requirement)
> course by ScholarNest. The course provided the scenario, the input data and the starter files
> (`config.py`, `setup_topics.py`, `verify_results.py`, `docker-compose.yml`).
> The producers, consumers and replay tool are my own work.

---

## Table of contents

- [Business problem](#business-problem)
- [Architecture](#architecture)
- [Project structure](#project-structure)
- [Components](#components)
- [Handling bad and repeated data](#handling-bad-and-repeated-data)
- [How to run](#how-to-run)
- [Results](#results)
- [Failure tests](#failure-tests)
- [What I learned](#what-i-learned)

---

## Business problem

ShopStream sells online across India. Last year its sales numbers came from a nightly batch job, so during the festival sale the team could not see sales as they happened. For this year the manager asked for three things:

1. Every valid order saved in a database with its **latest status**.
2. **Live sales numbers** for each delivery zone.
3. The ability to **replay** Kafka data and rebuild the numbers for any time period.

Partner apps send messy data, so a bad event must not stop the pipeline, and a good event must not be lost if a program crashes.

---

## Architecture

```mermaid
flowchart LR
    subgraph Producers
        OS["Order Service<br/>orders.jsonl"]
        FS["Fulfilment Service<br/>fulfilment.jsonl"]
    end

    subgraph Kafka["Kafka cluster (3 brokers)"]
        T["shop.orders<br/>4 partitions, RF 3<br/>1 partition per zone"]
        DLQ["shop.orders.dlq<br/>3 partitions, RF 3"]
    end

    subgraph Consumers
        OL["Order Loader<br/>group: order-loader"]
        SA["Sales Aggregator<br/>group: sales-aggregator"]
    end

    RP["Replay tool<br/>(no consumer group offsets)"]

    OS --> T
    FS --> T
    T --> OL
    T --> SA
    OL -- bad messages --> DLQ
    OL --> ODB[("orders.db<br/>orders")]
    SA --> SDB[("sales.db<br/>sales_by_minute")]
    T -. read by time .-> RP
    RP -. compare .-> SDB
```

| Topic | Partitions | Replication | Purpose |
|---|---|---|---|
| `shop.orders` | 4 | 3 | All order events. Partition = zone (`NORTH` 0, `SOUTH` 1, `EAST` 2, `WEST` 3) |
| `shop.orders.dlq` | 3 | 3 | Dead-letter topic for messages that fail validation |

Both topics use `min.insync.replicas=2`, so with `acks=all` a write survives the loss of one broker.

---

## Project structure

```
Kafka-ShopStream/
├── README.md
├── requirements.txt
├── docker-compose.yml          # 3-broker Kafka cluster (KRaft mode)
├── data/
│   ├── orders.jsonl            # input for the Order Service
│   ├── fulfilment.jsonl        # input for the Fulfilment Service
│   └── expected_results.json   # the numbers the pipeline must produce
└── shopstream/
    ├── config.py               # brokers, topic names, database files, zones
    ├── validation.py           # event rules shared by every consumer
    ├── producers/
    │   ├── common.py           # shared producer logic
    │   ├── order_service.py
    │   └── fulfilment_service.py
    ├── consumers/
    │   ├── order_loader.py     # latest status per order -> orders.db, bad events -> DLQ
    │   └── sales_aggregator.py # orders and revenue per zone per minute -> sales.db
    └── tools/
        ├── setup_topics.py     # create (or --reset) the topics
        ├── replay.py           # rebuild sales for a time window from Kafka
        └── verify_results.py   # compare the results with expected_results.json
```

`orders.db` and `sales.db` are created when the pipeline runs and are not stored in Git.

---

## Components

### Producers: Order Service and Fulfilment Service

Both services share `producers/common.py`:

- Read the input file line by line. Good JSON events use `order_id` as the message key, so all events of one order stay in order on one partition.
- Send each event to the partition of its zone. Events with a missing or unknown zone go to Kafka's default partition so the consumer can reject them.
- Add `event_time` (UTC) when it is missing.
- Send lines that are not JSON unchanged and without a key, so the consumer can move them to the DLQ.
- **Idempotent producer with `acks=all`**: retries cannot create duplicates, and a write is confirmed only after the in-sync replicas have it.
- Batching with `linger.ms=500`, `batch.size=10000` and `snappy` compression.
- A delivery callback counts messages per partition and reports failures. On a full local queue (`BufferError`) the producer waits and tries again.
- `flush()` before exit, and exit code 1 if any message failed.
- `--rate` (messages per second) and `--limit` (message cap) options.

### Order Loader (`order-loader` group)

- Validates every message (see [below](#handling-bad-and-repeated-data)) and saves good events to `orders.db`, table `orders`.
- **Status never moves backward**: `CREATED` < `PAID` < `SHIPPED` < `DELIVERED`, with `CANCELLED` highest. A late `ORDER_SHIPPED` cannot overwrite `DELIVERED`.
- Accepts status events that arrive before `ORDER_CREATED`, and fills in the customer and amount when the create event comes.
- Sends bad messages to `shop.orders.dlq` with the original key and value and the headers `error`, `source` (topic-partition-offset) and `failed_at`. It waits for Kafka to confirm each DLQ write.
- **Save first, commit after**: auto commit is off, and the offset is committed only after the database transaction is done. A crash can only cause a message to be read again, never lost.
- `cooperative-sticky` assignment, so two or more copies share the partitions and a rebalance moves only the partitions that must move. Progress is committed when partitions are revoked.
- Stops cleanly on Ctrl+C.

### Sales Aggregator (`sales-aggregator` group)

- A separate consumer group, so it reads every event independently of the loader.
- Counts only valid `ORDER_CREATED` events and groups them by **zone and minute**.
- The minute comes from the **timestamp Kafka stores in the message**, not from the time the consumer reads it, so the numbers are the same however late the consumer runs.
- Writes to `sales.db`, table `sales_by_minute`, with an upsert (`ON CONFLICT ... DO UPDATE`).
- Same save-first, commit-after rule as the loader. On stop it prints orders and revenue per zone.

### Replay tool

- `--from` and `--to` in UTC (start included, end not included).
- Uses `offsets_for_times()` to find the first offset of the window in each partition, then reads until the end time.
- Assigns partitions by hand and never commits, so it does not change the offsets of the real consumer groups.
- Applies the Sales Aggregator's rules, then compares its totals with `sales.db` for the same window and prints `MATCH` or `DIFFERENT`.

---

## Handling bad and repeated data

The two input files (371 lines in total) contain problems added on purpose. Every rule lives in one place, `shopstream/validation.py`, so the loader, the aggregator and the replay tool always agree on what a good event is.

| Problem in the data | What happens |
|---|---|
| Line is not JSON (2) | Sent to the DLQ: `not valid JSON` |
| Missing `order_id` or `zone` (2) | Sent to the DLQ: `missing <field>` |
| Zone not `NORTH`/`SOUTH`/`EAST`/`WEST` (2) | Sent to the DLQ: `unknown zone` |
| Amount zero or negative (2) | Sent to the DLQ: `amount must be greater than 0` |
| Amount is text (1) | Sent to the DLQ: `amount is not a number` |
| Unknown event type (1) | Sent to the DLQ: `unknown event_type` |
| Same `event_id` sent again (3) | Skipped. Each database keeps a `processed_events` table, and the event and its effect are saved in one transaction |
| Status events out of order | Status only moves forward, so the final status is correct |

---

## How to run

**Requirements:** Docker, Python 3.9+.

All commands are run from the repository root.

```bash
# 1. Start the 3 Kafka brokers
docker compose up -d

# 2. Install the Python library
pip install -r requirements.txt

# 3. Create the topics (add --reset to delete topics and databases and start again)
python -m shopstream.tools.setup_topics

# 4. Start the consumers (one terminal each)
python -m shopstream.consumers.order_loader
python -m shopstream.consumers.sales_aggregator

# 5. Send the events
python -m shopstream.producers.order_service --rate 20
python -m shopstream.producers.fulfilment_service --rate 20

# 6. When the consumers have caught up, stop them with Ctrl+C, then check the results
python -m shopstream.tools.verify_results

# 7. Rebuild the sales for a time window and compare with sales.db
#    (UTC; use the minutes your Sales Aggregator printed)
python -m shopstream.tools.replay --from "2026-12-24 10:20" --to "2026-12-24 10:22"
```

The brokers listen on `localhost:9092`, `9094` and `9095`. To use other addresses, set the `KAFKA_BOOTSTRAP` environment variable.

---

## Results

`verify_results.py` compares the pipeline output with `data/expected_results.json` and prints `ALL CHECKS PASSED` when everything matches.

| Zone | Orders | Revenue (INR) |
|---|---:|---:|
| NORTH | 28 | 110,172 |
| SOUTH | 40 | 109,210 |
| EAST | 21 | 56,429 |
| WEST | 31 | 148,769 |
| **Total** | **120** | **424,580** |

| Final status | Orders |
|---|---:|
| CREATED | 19 |
| PAID | 13 |
| SHIPPED | 30 |
| DELIVERED | 50 |
| CANCELLED | 8 |

Messages in the DLQ: **10**.

---

## Failure tests

| Test | How | Expected result |
|---|---|---|
| Scale out | Start two Order Loaders | Each prints `Assigned:` with a different set of partitions |
| Graceful stop | Stop one loader with Ctrl+C | It commits and leaves; the other loader takes over its partitions |
| Crash | Kill a loader with `kill -9`, then restart it | Some messages are read again, duplicates are skipped, and `verify_results` still passes. Kafka may take up to 45 seconds to notice the dead consumer |
| Broker down | Stop one broker (`docker stop kafka-2`) while producing | No message is lost, because 2 in-sync replicas are still available |
| Replay | Run `replay` over the window when the producers ran | `MATCH` |

---

## What I learned

- **Delivery guarantees come from the order of steps.** Saving to the database before committing the offset gives at-least-once delivery. Adding a `processed_events` table in the same transaction makes the result correct even when a message is read twice.
- **Keys and partitions decide ordering.** Kafka keeps order only inside one partition, so events of the same order must share a key and a partition. Status events can still arrive out of order across the two producers, so the loader has to handle that itself.
- **One rule set, many readers.** Putting validation in one module keeps the loader, the aggregator and the replay tool consistent, which is what makes the replay `MATCH` meaningful.
- **Event time, not processing time.** Using the Kafka message timestamp lets the aggregator and the replay tool get the same minute for the same message.
