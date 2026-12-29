# OrderStream

OrderStream is a Kafka-based, event-driven order processing system built with Java and Spring Boot. It separates order management, inventory reservation, payment processing, and notifications into independently scalable services communicating through asynchronous events. The system is designed around a Saga workflow, idempotent consumers, transactional outbox publishing, and failure recovery to demonstrate reliable distributed processing and eventual consistency without distributed database transactions.

## Architecture

The diagram represents the completed system design.

```mermaid
flowchart TD
    Client[REST Client] -->|POST /orders| Order[Order Service]
    Order <--> ODB[(Order DB + Outbox)]

    subgraph Streaming["Apache Kafka Cluster"]
        K["Event Topics<br/>Partitioned by orderId<br/>3 brokers · Replicated partitions"]
        DLT["Dead-letter Topics"]
    end

    Order -->|OrderCreated / OrderConfirmed / OrderCancelled| K
    K -->|OrderCreated / PaymentFailed| Inventory[Inventory Service]
    Inventory <--> IDB[(Inventory DB + Outbox)]
    Inventory -->|InventoryReserved / InventoryRejected| K

    K -->|InventoryReserved| Payment[Payment Service]
    Payment <--> PDB[(Payment DB + Outbox)]
    Payment -->|PaymentCompleted / PaymentFailed| K

    K -->|InventoryRejected / Payment outcome| Order
    K -->|OrderConfirmed / OrderCancelled| Notification[Notification Service]

    Inventory -.->|Exhausted retries| DLT
    Payment -.->|Exhausted retries| DLT
    Notification -.->|Exhausted retries| DLT
    Order -.->|Exhausted retries| DLT

    K --- UI[Kafka UI]
    Services["Service and broker metrics"] --> Prometheus --> Grafana
```

### Order lifecycle

1. The order service persists the order and publishes an `OrderCreated` event through the transactional outbox.
2. The inventory service reserves stock and publishes the reservation result.
3. The payment service processes payment after inventory is reserved.
4. The order service confirms or cancels the order based on the outcome. A failed payment triggers inventory release as a compensating action.
5. The notification service consumes the final order status.

### Engineering highlights

- **Scalability:** Partitioning by order ID, independent consumer groups, and horizontal consumer scaling.
- **Reliability:** At-least-once delivery, idempotent processing, bounded retries, and dead-letter topics.
- **Consistency:** PostgreSQL-backed service state, transactional outbox, and Saga compensation.
- **Resilience:** Replicated Kafka partitions, broker failover, and offset-based recovery.
- **Observability:** Consumer lag, Kafka UI, Prometheus metrics, and Grafana dashboards.

## Tech stack

Java 17 · Spring Boot · Spring Kafka · Apache Kafka (KRaft) · PostgreSQL · Maven · React · TypeScript · Vite · Tailwind CSS · Recharts · Docker Compose · Kafka UI · Prometheus · Grafana

## Getting started

**Prerequisites:** Docker with Docker Compose. Java 17+ is needed only to run the tests or run services outside Docker; Maven is provided through the included wrapper.

```bash
git clone https://github.com/Raghav242/OrderStream.git
cd OrderStream

cp .env.example .env     # optional: change ports or passwords
docker compose up -d --build
```

This starts a three-broker KRaft Kafka cluster, PostgreSQL, the four services, the dashboard, Kafka UI, Prometheus, and Grafana. The services wait for Kafka and PostgreSQL to be healthy, apply their Flyway migrations, and create their topics with 3 partitions, replication factor 3, and `min.insync.replicas=2`. `docker compose ps` shows each container's health.

| Component | Address |
|---|---|
| Dashboard | http://localhost:5173 |
| order-service · inventory-service · payment-service · notification-service | `localhost:8080` · `8081` · `8082` · `8083` |
| Kafka UI | http://localhost:8090 |
| Grafana (dashboard **OrderStream**, login `admin`/`admin`) | http://localhost:3000 |
| Prometheus | http://localhost:9090 |
| Kafka brokers (from the host) | `localhost:19092`, `localhost:29092`, `localhost:39092` |
| PostgreSQL (database `orderstream`) | `localhost:5432` |

| Module | Consumes | Publishes |
|---|---|---|
| `order-events` | – | Shared event records and topic names |
| `kafka-support` | – | Shared idempotent consumption, transactional outbox, retries, dead-letter topics and replay, event history, failure simulation, metrics |
| `order-service` | `inventory.rejected`, `payments.completed`, `payments.failed` | `orders.created`, `orders.confirmed`, `orders.cancelled` |
| `inventory-service` | `orders.created`, `payments.failed` | `inventory.reserved`, `inventory.rejected`, `inventory.released` |
| `payment-service` | `inventory.reserved` | `payments.completed`, `payments.failed` |
| `notification-service` | `orders.confirmed`, `orders.cancelled` | – |

Every event is JSON with an `eventType` property (for example `"eventType":"PaymentFailed"`) and is keyed by `orderId`.

Each service owns a PostgreSQL schema (`orders`, `inventory`, `payments`, `notifications`) with its own login. An event handler records the event's `eventId` in `processed_events`, applies the business change, and writes the events it produces to an `outbox` table, all in one database transaction; the Kafka offset is committed afterwards. A redelivered event (after a retry, rebalance, restart, replay, or duplicate publish) is found in `processed_events` and skipped. The outbox relay publishes pending events in Kafka transactions with an idempotent `acks=all` producer, and only one instance of a service publishes at a time, in outbox order. Consumers read with `read_committed`. As a result, an event is published if and only if its state change committed, and retries and restarts cannot repeat a business operation.

To run services outside Docker, start only the infrastructure (`docker compose up -d kafka-1 kafka-2 kafka-3 postgres`), run `./mvnw package`, and start a jar such as `java -jar payment-service/target/payment-service-0.0.1-SNAPSHOT.jar`. The defaults connect to `localhost`. To add an instance of a service, start another jar with a different `--server.port`.

### Dashboard

The dashboard at http://localhost:5173 (`frontend/`) shows order statistics, throughput, service and broker health, and consumer lag; creates single or bulk orders and draws each order's saga with topics, partitions, and offsets; edits stock; lists payments; explores brokers, topics, ISR, and consumer groups; runs guided failure experiments; and inspects and replays dead letters. Its nginx container serves the build and proxies `/api/<service>/` to the services' application endpoints and health checks and `/api/prometheus/` to read-only PromQL queries; other actuator endpoints are not exposed.

To develop it, run the stack, stop the dashboard container (`docker compose stop frontend`), and start Vite, which proxies `/api` to the services' host ports:

```bash
cd frontend
npm install
npm run dev        # http://localhost:5173
```

### REST API

| Service | Endpoints |
|---|---|
| order | `POST /orders` · `GET /orders[?status=PENDING]` · `GET /orders/stats` · `GET /orders/{orderId}` |
| inventory | `GET /inventory` (stock and active reservations) · `GET /inventory/reservations[?status=RELEASED]` · `GET /inventory/reservations/{orderId}` · `PUT /inventory/{product}` with `{"available": 5}` |
| payment | `GET /payments` · `GET /payments/{orderId}` |
| notification | `GET /notifications[?orderId=]` |
| every service | `GET /events[?orderId=]` (events consumed, published, or pending in the outbox) · `GET /dlt` · `GET /dlt/{topic}` · `POST /dlt/{topic}/replay[?partition=&offset=]` · `GET`, `PUT`, `DELETE /simulations/failures/{orderId}` · `POST /simulations/aborted-transaction` · `POST /simulations/redeliver/{orderId}` (re-sends the service's published events for the order) · `GET /kafka/cluster` (brokers, partitions, ISR, consumer group lag) · `/actuator/health` · `/actuator/prometheus` |

### Create an order

`POST http://localhost:8080/orders`

```json
{
  "orderId": "ORD-101",
  "product": "Laptop",
  "quantity": 2,
  "amount": 2000.00
}
```

The API returns `202 Accepted` with the order in `PENDING` status. Downstream processing happens asynchronously. `GET /orders/{orderId}` returns the final status. Reusing an `orderId` returns `409 Conflict`.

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

Each service logs `[RECEIVED]`, `[OUTBOX]`, and `[PUBLISHED]` lines with the topic, event type, key, partition, and offset. For ORD-103, the flow is `OrderCreated → InventoryReserved → PaymentFailed → InventoryReleased + OrderCancelled`, with the same partition on every topic. Read the compensation events directly:

```bash
docker compose exec kafka-1 /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic inventory.released --from-beginning --property print.key=true --timeout-ms 5000
```

In Git Bash, prefix `docker compose exec` commands with `MSYS_NO_PATHCONV=1`.

### Verify retries and dead-letter topics

Technical failures are retried 3 times with exponential backoff (1s, 2s, 4s). A record that still fails, or that fails permanently (malformed JSON, an unexpected event type), is published to `<topic>.DLT` on the same partition, with its original key and payload and `kafka_dlt-*` failure headers. The source offset is committed only after the DLT write succeeds. Business outcomes such as insufficient stock or a declined payment are not failures; they stay normal saga events.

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
curl -X POST localhost:8082/dlt/inventory.reserved/replay   # status REPLAYED
curl localhost:8080/orders/ORD-201                          # CONFIRMED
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

- **No PostgreSQL in the transaction.** A Kafka transaction covers Kafka writes (and consumer offsets in Kafka-to-Kafka processing). Consistency between PostgreSQL and Kafka comes from the outbox. If the relay crashes after the Kafka commit but before it marks the rows published, it sends the batch again, and consumers drop the copies by `eventId`. Delivery is at-least-once; effects are exactly-once through idempotency.
- **Only `read_committed` consumers get atomicity.** `read_uncommitted` readers, including some tools, also see aborted records.
- **Markers use offsets.** Commit and abort markers take up offsets, so offsets have gaps, and an idle consumer group can show a lag of about 1 per partition after transactional writes.
- **Open transactions block readers.** An open transaction holds back `read_committed` consumers on its partitions until it commits, aborts, or times out (`transaction.timeout.ms`).
- **Unique `transactional.id`.** Each instance needs its own (the instance id, which defaults to the container hostname). A second producer with the same id fences the first.
- **The transaction log needs 2 brokers.** It is replicated 3 times with `min.insync.replicas=2`, so with fewer than 2 brokers transactional writes stop and events wait in the outbox.

### Observability

- **Grafana:** the **OrderStream** dashboard shows request and event rates, duplicates skipped, outbox backlog, failed deliveries, dead-lettered and replayed records, consumer group lag, broker count, under-replicated partitions, and listener latency.
- **Kafka UI:** topics, partitions, consumer groups, and messages, including DLTs.
- **Prometheus:** scrapes every service's `/actuator/prometheus` and `kafka-exporter`.

### Tests

`./mvnw verify` runs integration tests for every service against an embedded Kafka broker and a PostgreSQL Testcontainer (Docker must be running). They cover retries, DLT routing and metadata, malformed payloads, duplicate deliveries, concurrent reservations, DLT replay recovery, compensation, and aborted Kafka transactions.

In `frontend/`, `npm test` runs the unit tests. `npm run e2e` runs the Playwright tests against the running stack at http://localhost:5173 (install the browser once with `npx playwright install chromium`); they create orders and an `E2E-Widget` product, and run every Failure Lab experiment.

### Inspect consumer groups

```bash
docker compose exec kafka-1 /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 --describe --group payment-group
```

Replace `payment-group` with `order-group`, `inventory-group`, or `notification-group` to inspect their committed offsets and consumer lag.

Stop everything with `docker compose down`. Data stays in Docker volumes; `docker compose down -v` deletes it.
