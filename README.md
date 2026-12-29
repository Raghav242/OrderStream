# OrderStream

OrderStream is an event-driven order processing and Kafka experimentation platform built with Spring Boot and React. Four independent microservices coordinate inventory reservations, simulated payments, and notifications through a choreography-based Saga. Persistent idempotency, transactional outbox publishing, replicated Kafka topics, and dead-letter recovery make the workflow resilient to duplicate delivery and service or broker failures. An interactive dashboard exposes the live order lifecycle, Kafka infrastructure, and failure experiments.

## Architecture

```mermaid
flowchart TD
    Browser["React dashboard"] --> Proxy["NGINX / API proxy"]

    subgraph Backend["Spring Boot microservices"]
        O["Order"]
        I["Inventory"]
        P["Payment"]
        N["Notification"]
    end

    Proxy --> O & I & P & N
    O & I & P & N <-->|Service-owned schemas| DB[("PostgreSQL<br/>Business state · Processed events · Outbox")]

    subgraph Kafka["Kafka · 3 KRaft brokers"]
        K["8 Saga topics + DLTs<br/>3 partitions · RF 3 · min ISR 2"]
    end

    O & I & P <-->|Outbox publish / consume| K
    K -->|Final order events| N
    N -.->|Dead letters / replay| K

    K --- UI["Kafka UI"]
    K --> Exporter["Kafka exporter"]
    Backend -->|Actuator metrics| Prom["Prometheus"]
    Exporter --> Prom
    Proxy -->|Read-only queries| Prom
    Prom --> Grafana["Grafana"]
```

**Saga flow:** `OrderCreated → InventoryReserved → PaymentCompleted → OrderConfirmed`. Insufficient stock produces `InventoryRejected` and cancels the order. A `PaymentFailed` event independently triggers inventory release and order cancellation; notifications consume the final order status.

## Dashboard

**Overview** — live order statistics, processing throughput, service and broker health, and consumer lag.

![OrderStream dashboard overview](docs/images/overview.png)

**Order lifecycle** — interactive Saga visualization with event details, topic, key, partition, offset, and timestamps.

![Order detail and Saga event timeline](docs/images/saga-flow.png)

**Kafka Explorer** — broker leadership, topic replication, partitions, ISR, and consumer group offsets.

![Kafka cluster and topic explorer](docs/images/kafka-explorer.png)

The dashboard also supports stock management, payment inspection, bulk order creation, failure injection, and controlled DLT replay.

## Engineering highlights

- **Event-driven architecture:** Eight typed JSON events keyed by `orderId`, independent consumer groups, and compensating Saga actions.
- **Reliable processing:** Atomic PostgreSQL state changes, processed-event tracking, and transactional outbox publishing. Delivery is at-least-once; idempotency protects business effects.
- **Failure recovery:** Three exponential-backoff retries (1s, 2s, 4s), dead-letter topics with failure metadata, and controlled replay.
- **Fault tolerance:** Three replicated KRaft brokers, `acks=all`, producer idempotence, and `read_committed` consumers. Pending outbox events survive broker outages.
- **Observability:** Spring Boot Actuator, Prometheus, Grafana, Kafka exporter, and Kafka UI.

## Tech stack

**Backend:** Java 17, Spring Boot, Spring Kafka, Apache Kafka, PostgreSQL, Flyway, Maven  
**Frontend:** React, TypeScript, Vite, Tailwind CSS, Recharts  
**Infrastructure:** Docker Compose, NGINX, Prometheus, Grafana, Kafka UI

## Getting started

**Prerequisite:** Docker with Docker Compose.

```bash
git clone https://github.com/Raghav242/OrderStream.git
cd OrderStream
cp .env.example .env
docker compose up -d --build
docker compose ps
```

Open **[http://localhost:5173](http://localhost:5173)** once the services are healthy. The stack includes the dashboard, four services, PostgreSQL, three Kafka brokers, and monitoring. Use `.env` to override local settings and ports.

| Component | Address |
|---|---|
| Dashboard | [localhost:5173](http://localhost:5173) |
| Order / Inventory / Payment / Notification APIs | Ports 8080 / 8081 / 8082 / 8083 |
| Kafka UI | [localhost:8090](http://localhost:8090) |
| Grafana | [localhost:3000](http://localhost:3000) |
| Prometheus | [localhost:9090](http://localhost:9090) |

### Try an experiment

Open **Failure Lab** to run successful orders, inventory rejection, payment failure and compensation, duplicate delivery, transient retries, or dead-letter recovery. Inspect the resulting orders and Saga event history, then explore the corresponding topics and consumer groups.

Alternatively, create an order directly:

```bash
curl -X POST http://localhost:8080/orders -H 'Content-Type: application/json' \
  -d '{"orderId":"ORD-101","product":"Laptop","quantity":1,"amount":999}'
curl http://localhost:8080/orders/ORD-101
```

The create endpoint returns `202 Accepted` with a pending order; query its status or follow the dashboard as the Saga completes. Payments above the configured limit (5000 by default) are declined.

See [Kafka experiments and recovery guide](docs/experiments.md) for CLI commands, broker failover, transactional visibility, and DLT replay.

### Tests

```bash
./mvnw verify                    # Java 17+; Docker for PostgreSQL Testcontainers
cd frontend
npm ci
npm test
npx playwright install chromium
npm run e2e                      # run against the running Docker stack
```

Stop with `docker compose down` (volumes are retained). This is a local experimentation environment; change default credentials and secure exposed APIs before deploying publicly.
