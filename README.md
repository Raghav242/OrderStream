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

Java 17 · Spring Boot · Spring Kafka · Apache Kafka (KRaft) · PostgreSQL · Maven · Docker Compose · Kafka UI · Prometheus · Grafana

## Getting started

**Prerequisites:** Java 17+ and Docker with Docker Compose. Maven is provided through the included wrapper.

The current local quickstart runs the order, inventory, payment, and notification services against a single broker, with in-memory state and simulated inventory and payment. Failed events are retried and then sent to dead-letter topics. Persistence, the outbox, persistent idempotency, and Kafka transactions are part of the target design above.

```bash
git clone https://github.com/Raghav242/OrderStream.git
cd OrderStream

docker compose up -d

./mvnw package
```

On Windows, run `.\mvnw.cmd package`.

Start each service in its own terminal. Each one creates the topics it uses, with 3 partitions.

```bash
java -jar order-service/target/order-service-0.0.1-SNAPSHOT.jar                # :8080
java -jar inventory-service/target/inventory-service-0.0.1-SNAPSHOT.jar        # :8081
java -jar payment-service/target/payment-service-0.0.1-SNAPSHOT.jar            # :8082
java -jar notification-service/target/notification-service-0.0.1-SNAPSHOT.jar  # :8083
```

| Module | Port | Consumes | Publishes |
|---|---|---|---|
| `order-events` | – | – | Shared event records and topic names |
| `kafka-support` | – | – | Shared retry and dead-letter handling, failure simulation |
| `order-service` | 8080 | `inventory.rejected`, `payments.completed`, `payments.failed` | `orders.created`, `orders.confirmed`, `orders.cancelled` |
| `inventory-service` | 8081 | `orders.created`, `payments.failed` | `inventory.reserved`, `inventory.rejected`, `inventory.released` |
| `payment-service` | 8082 | `inventory.reserved` | `payments.completed`, `payments.failed` |
| `notification-service` | 8083 | `orders.confirmed`, `orders.cancelled` | – |

Every event is JSON with an `eventType` property (for example `"eventType":"PaymentFailed"`) and is keyed by `orderId`. To run another instance of a service, pass a different `--server.port`. State is held in memory per instance, so run a single order-service and inventory-service.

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

The API returns `202 Accepted` with the order in `PENDING` status. Downstream processing happens asynchronously. `GET /orders/{orderId}` returns the final status.

### Verify the saga

Initial stock is Laptop 10, Phone 25, Headphones 50. Payments above 5000 are declined (`payment.max-amount`).

| Scenario | Request body | Expected result |
|---|---|---|
| Success | `{"orderId":"ORD-101","product":"Laptop","quantity":2,"amount":2000.00}` | Order `CONFIRMED`; Laptop stock 10 → 8; payment `COMPLETED`; confirmation notification |
| Inventory rejected | `{"orderId":"ORD-102","product":"Laptop","quantity":50,"amount":1000.00}` | Order `CANCELLED` ("Insufficient stock"); stock unchanged; no payment |
| Payment failed (compensation) | `{"orderId":"ORD-103","product":"Laptop","quantity":3,"amount":9000.00}` | Stock reserved (8 → 5), then payment `FAILED`, inventory released (5 → 8), order `CANCELLED` |

Check each service's state:

```bash
curl localhost:8080/orders/ORD-103
curl localhost:8081/inventory        # stock and active reservations
curl localhost:8082/payments
curl localhost:8083/notifications
```

Each service logs `[RECEIVED]` and `[PUBLISHED]` lines with the topic, event type, key, partition, and offset. For ORD-103, the logs show the flow `OrderCreated → InventoryReserved → PaymentFailed → InventoryReleased + OrderCancelled`, with the same partition on every topic. Read the compensation events directly:

```bash
docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic inventory.released --from-beginning --property print.key=true --timeout-ms 5000
```

### Verify retries and dead-letter topics

Technical failures are retried 3 times with exponential backoff (1s, 2s, 4s). A record that still fails, or that fails permanently (malformed JSON, an unexpected event type), is published to `<topic>.DLT` on the same partition, with its original key and payload and `kafka_dlt-*` failure headers. The source offset is committed only after the DLT write succeeds. Business outcomes such as insufficient stock or a declined payment are not failures; they stay normal saga events.

Failures are simulated by the `orderId`: `FAIL-<SERVICE>-TRANSIENT-<n>-...` fails the first `n` attempts in that service, and `FAIL-<SERVICE>-PERMANENT-...` always fails. `<SERVICE>` is `ORDER`, `INVENTORY`, `PAYMENT`, or `NOTIFICATION`. Turn this off with `--orderstream.failure-simulation.enabled=false`.

| Scenario | `orderId` | Expected result |
|---|---|---|
| Transient, recovers | `FAIL-PAYMENT-TRANSIENT-2-1` | payment-service logs `[RETRY] attempt 1/4` and `2/4`, then the order is `CONFIRMED` |
| Retries exhausted | `FAIL-PAYMENT-TRANSIENT-5-1` | `[RETRY]` attempts 1–4, then `[DLT]`; the event is in `inventory.reserved.DLT`; the order stays `PENDING` |
| Permanent | `FAIL-INVENTORY-PERMANENT-1` | `[RETRY] attempt 1/4`, then `[DLT]` immediately; the event is in `orders.created.DLT` |

Send a malformed event; it reaches `orders.created.DLT` byte-for-byte:

```bash
echo 'BAD-1|{"eventType":"OrderCreated","orderId":' | docker exec -i kafka \
  /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 \
  --topic orders.created --property parse.key=true --property "key.separator=|"
```

Inspect a DLT with its failure headers (original topic, partition, offset, consumer group, exception):

```bash
docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic orders.created.DLT --from-beginning --timeout-ms 5000 \
  --property print.key=true --property print.partition=true --property print.headers=true
```

`./mvnw verify` runs the integration tests for these scenarios against an embedded Kafka broker.

### Inspect consumer groups

```bash
docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 --describe --group payment-group
```

Replace `payment-group` with `order-group`, `inventory-group`, or `notification-group` to inspect their committed offsets and consumer lag.

Stop local infrastructure with `docker compose down`.
