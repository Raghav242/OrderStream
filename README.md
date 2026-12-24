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

The current local quickstart runs the Kafka order workflow from a single Spring Boot application and broker; the multi-service architecture above is the target design.

```bash
git clone https://github.com/Raghav242/OrderStream.git
cd OrderStream

docker compose up -d

docker exec kafka /opt/kafka/bin/kafka-topics.sh --create --if-not-exists \
  --bootstrap-server localhost:9092 --topic orders.created \
  --partitions 1 --replication-factor 1

./mvnw spring-boot:run
```

On Windows, run `.\mvnw.cmd spring-boot:run`.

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

The API returns `202 Accepted` with the published event. Downstream processing happens asynchronously.

### Inspect consumer groups

```bash
docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 --describe --group payment-group
```

Replace `payment-group` with `inventory-group` or `notification-group` to inspect their committed offsets and consumer lag.

Stop local infrastructure with `docker compose down`.
