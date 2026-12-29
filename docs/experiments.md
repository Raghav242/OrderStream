# Kafka experiments and recovery

Start the stack using the [quickstart](../README.md#getting-started). Use fresh order IDs and account for existing inventory and records when repeating these examples.

### Verify the saga

Initial stock is Laptop 10, Phone 25, Headphones 50. Payments above 5000 are declined (`PAYMENT_MAX_AMOUNT`).

| Scenario | Request body | Expected result |
|---|---|---|
| Success | `{"orderId":"ORD-101","product":"Laptop","quantity":2,"amount":2000.00}` | Order `CONFIRMED`; Laptop stock 10 → 8; payment `COMPLETED`; confirmation notification |
| Inventory rejected | `{"orderId":"ORD-102","product":"Laptop","quantity":50,"amount":1000.00}` | Order `CANCELLED` ("Insufficient stock"); stock unchanged; no payment |
| Payment failed (compensation) | `{"orderId":"ORD-103","product":"Laptop","quantity":3,"amount":9000.00}` | Stock reserved (8 → 5), then payment `FAILED`, inventory released (5 → 8), order `CANCELLED` |

Check each service's state and the event history of an order:

```bash
curl localhost:8080/orders/ORD-103
curl localhost:8081/inventory
curl localhost:8082/payments
curl localhost:8083/notifications
curl "localhost:8081/events?orderId=ORD-103"
```

Each service logs `[RECEIVED]`, `[OUTBOX]`, and `[PUBLISHED]` lines with the topic, event type, key, partition, and offset. For ORD-103, `PaymentFailed` triggers `InventoryReleased` and `OrderCancelled` independently. With the current equal partition counts and keyed partitioner, its events map to the same partition number in each topic. Read the compensation events directly:

```bash
docker compose exec kafka-1 /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic inventory.released --from-beginning --property print.key=true --timeout-ms 5000
```

In Git Bash, prefix `docker compose exec` commands with `MSYS_NO_PATHCONV=1`.

### Verify retries and dead-letter topics

Technical failures are retried 3 times with exponential backoff (1s, 2s, 4s). A record that still fails, or that fails permanently (malformed JSON, an unexpected event type), is published to `<topic>.DLT` on the same partition, with its original key, payload (malformed bytes preserved exactly; valid events may be reserialized), and `kafka_dlt-*` failure headers. The source offset is committed only after the DLT write succeeds. Business outcomes such as insufficient stock or a declined payment are not failures; they stay normal saga events.

Failures are simulated by the `orderId`: `FAIL-<SERVICE>-TRANSIENT-<n>-...` fails the first `n` attempts in that service, and `FAIL-<SERVICE>-PERMANENT-...` always fails. `<SERVICE>` is `ORDER`, `INVENTORY`, `PAYMENT`, or `NOTIFICATION`. A failure can also be switched on and off for any `orderId` at runtime (see below). Disable simulation with `FAILURE_SIMULATION_ENABLED=false`.

| Scenario | `orderId` | Expected result |
|---|---|---|
| Transient, recovers | `FAIL-PAYMENT-TRANSIENT-2-1` | payment-service logs `[RETRY] attempt 1/4` and `2/4`, then the order is `CONFIRMED` |
| Retries exhausted | `FAIL-PAYMENT-TRANSIENT-5-1` | `[RETRY]` attempts 1–4, then `[DLT]`; the event is in `inventory.reserved.DLT`; the order stays `PENDING` |
| Permanent | `FAIL-INVENTORY-PERMANENT-1` | `[RETRY] attempt 1/4`, then `[DLT]` immediately; the event is in `orders.created.DLT` |

Send a malformed event; it reaches `orders.created.DLT` byte-for-byte, and `curl localhost:8081/dlt/orders.created` shows it with its failure metadata:

```bash
echo 'BAD-1|{"eventType":"OrderCreated","orderId":' | docker compose exec -T kafka-1 \
  /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 \
  --topic orders.created --property parse.key=true --property "key.separator=|"
```

### Recover a failed workflow

Make payment fail permanently for one order, let it reach the DLT, fix the cause, and replay:

```bash
curl -X PUT localhost:8082/simulations/failures/ORD-201 -H 'Content-Type: application/json' -d '{"mode":"PERMANENT"}'
curl -X POST localhost:8080/orders -H 'Content-Type: application/json' \
  -d '{"orderId":"ORD-201","product":"Phone","quantity":1,"amount":300}'

curl "localhost:8080/orders?status=PENDING"          # ORD-201 is stuck
curl localhost:8082/dlt                              # inventory.reserved.DLT: 1 pending
curl localhost:8082/dlt/inventory.reserved           # payload, key, exception, original offset

curl -X DELETE localhost:8082/simulations/failures/ORD-201
# Replace P and O with the partition and offset of the ORD-201 dead letter from the preceding GET.
curl -X POST 'http://localhost:8082/dlt/inventory.reserved/replay?partition=P&offset=O'
curl localhost:8080/orders/ORD-201                          # eventually CONFIRMED
```

Replay sends the dead letter back to its source topic and partition with its original key, payload, and headers. Each dead letter is replayed at most once (a second replay returns `ALREADY_REPLAYED`), and a service replays only the dead letters of its own consumer group.

### Verify duplicates, restarts, and broker failover

- **Duplicate delivery:** re-publish an existing event (same `eventId`). The consumer logs `[DUPLICATE] ... already processed; skipped` and nothing changes.
  ```bash
  docker compose exec -T kafka-1 /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
    --topic orders.created --from-beginning --property print.key=true --property key.separator='|' \
    --timeout-ms 5000 | grep '^ORD-101|' | docker compose exec -T kafka-1 /opt/kafka/bin/kafka-console-producer.sh \
    --bootstrap-server localhost:9092 --topic orders.created --property parse.key=true --property "key.separator=|"
  ```
- **Service crash:** run `docker compose kill payment-service`, place orders (they stay `PENDING`), then `docker compose start payment-service`. Every order completes, with exactly one payment and one notification each.
- **Broker failover:** run `docker compose stop kafka-2`. Orders still complete, because 2 of 3 replicas are in sync. Then run `docker compose stop kafka-3`. New orders are accepted but stay `PENDING`, and their events wait in the outbox (`orderstream_outbox_pending` in Grafana), because `acks=all` needs 2 in-sync replicas. Run `docker compose start kafka-2` and the outbox drains and the orders complete. Finish with `docker compose start kafka-3`.

### Kafka transactions

The outbox relay writes each batch of events in a Kafka transaction, and every consumer uses `read_committed`. To see an aborted transaction, run:

```bash
curl -X POST localhost:8080/simulations/aborted-transaction -H 'Content-Type: application/json' -d '{"orderId":"TX-ABORT-1"}'

# The record is in the log, but only read_uncommitted readers see it; inventory-service never receives it.
docker compose exec -T kafka-1 /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic orders.created --from-beginning --property print.key=true --timeout-ms 5000 \
  --isolation-level read_uncommitted | grep TX-ABORT-1
docker compose exec -T kafka-1 /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic orders.created --from-beginning --property print.key=true --timeout-ms 5000 \
  --isolation-level read_committed | grep TX-ABORT-1      # no output
```

Limitations:

- **No PostgreSQL in the transaction.** A Kafka transaction covers Kafka writes (and consumer offsets in Kafka-to-Kafka processing). Consistency between PostgreSQL and Kafka comes from the outbox. If the relay crashes after the Kafka commit but before it marks the rows published, it sends the batch again, and consumers drop the copies by `eventId`. Delivery is at-least-once; database-backed business effects are protected by idempotency.
- **Only `read_committed` consumers get atomicity.** `read_uncommitted` readers, including some tools, also see aborted records.
- **Markers use offsets.** Commit and abort markers take up offsets, so offsets have gaps, and an idle consumer group can show a lag of about 1 per partition after transactional writes.
- **Open transactions block readers.** An open transaction holds back `read_committed` consumers on its partitions until it commits, aborts, or times out (`transaction.timeout.ms`).
- **Unique `transactional.id`.** Each instance needs its own (the instance id, which defaults to the container hostname). A second producer with the same id fences the first.
- **The transaction log needs 2 brokers.** It is replicated 3 times with `min.insync.replicas=2`, so with fewer than 2 brokers transactional writes stop and events wait in the outbox.

### Inspect consumer groups

```bash
docker compose exec kafka-1 /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 --describe --group payment-group
```

Replace `payment-group` with `order-group`, `inventory-group`, or `notification-group` to inspect their committed offsets and consumer lag.

To develop the frontend, stop the dashboard container (`docker compose stop frontend`), then run `npm ci` and `npm run dev` in `frontend/`.
