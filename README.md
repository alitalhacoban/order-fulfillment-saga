# order-fulfillment-saga

An order fulfillment system built with microservices. A user places an order, stock is reserved,
payment is taken and shipping is started, all coordinated as a distributed transaction with the
**Saga Orchestration** pattern.

> Work in progress. See the roadmap in [CLAUDE.md](CLAUDE.md#8-roadmap).

## Goals

- Saga orchestration with compensation flows
- Reliable messaging with the **Transactional Outbox** and **Inbox (idempotent consumer)** patterns
- Event-driven communication over Kafka, synchronous queries over gRPC

## Services

| Service | Responsibility |
|---|---|
| `order-service` | Order lifecycle and the saga orchestrator |
| `inventory-service` | Products, stock reservation and release |
| `payment-service` | Mock payment and refund |
| `shipping-service` | Shipment creation and cancellation |

Shared modules:

| Module | Content |
|---|---|
| `common-events` | Kafka message contracts: metadata, envelope, header names, topic names |
| `grpc-contracts` | gRPC `.proto` definitions and generated stubs (inventory `ProductService`) |

Planned: `api-gateway` and `notification-service`.

Outbox and inbox infrastructure is not shared: each service keeps its own copy in its `messaging` package.

## Messaging Conventions

- **Topics:** one topic per message type, `<owner-service>.<message-name>.<command|reply|event>.v<N>`
  (e.g. `inventory.reserve-stock.command.v1`, `inventory.stock-reserved.reply.v1`). The owner of a command
  topic is the service that executes it; reply and event topics belong to the producing service.
  All names live in `Topics` (`common-events`).
- **Headers:** `messageId` (UUID), `correlationId` (UUID, the order id), `eventType` (plain contract name such as
  `ReserveStockCommand`), `occurredAt` (ISO-8601 UTC). All values are UTF-8 strings.
- **Value:** the payload alone, as a JSON string.

## Tech Stack

Java 21, Spring Boot 4.1, Spring Cloud 2025.1, Maven (multi-module), PostgreSQL (database per service),
Liquibase, Spring Data JPA, Apache Kafka (KRaft), gRPC, Keycloak, Testcontainers, Docker Compose.

## Prerequisites

- JDK 21
- Docker (required by the Testcontainers-based tests)

## Build

```bash
./mvnw clean verify
```

## Architecture

_TBD (step 11.1)._

## Running Locally

Start the local infrastructure with Docker Compose:

```bash
cp .env.example .env        # first run only; .env is git-ignored
docker compose up -d --wait
```

| Component | Address (from host) | Notes |
|---|---|---|
| Kafka (KRaft, single broker) | `localhost:9092` | Containers use `kafka:29092`; topic auto-creation is disabled |
| Kafka UI | http://localhost:8090 | |
| `order-db` | `localhost:5433` | PostgreSQL 17, credentials in `.env` |
| `inventory-db` | `localhost:5434` | |
| `payment-db` | `localhost:5435` | |
| `shipping-db` | `localhost:5436` | |

Stop with `docker compose down` (data is kept in named volumes); add `-v` to wipe all data.

### Running a Service

Each service reads its database credentials from the root `.env` file
(`spring.config.import=optional:file:.env[.properties]`), so no extra IDE setup is needed once the
infrastructure is up:

```bash
./mvnw -pl order-service spring-boot:run
```

All services can run at the same time; each has its own HTTP port (override with `SERVER_PORT`):

| Service | HTTP port | gRPC port |
|---|---|---|
| `order-service` | `8081` | |
| `inventory-service` | `8082` | `9082` (override with `GRPC_SERVER_PORT`) |
| `payment-service` | `8083` | |
| `shipping-service` | `8084` | |

Port `8080` is reserved for the planned `api-gateway`.

`order-service` calls inventory over gRPC at `localhost:9082` by default; override with `INVENTORY_GRPC_HOST` /
`INVENTORY_GRPC_PORT`. Inventory must be running to create orders.

Real environment variables take precedence over `.env`. The host and port default to the Compose mapping
and can be overridden with `<SERVICE>_DB_HOST` / `<SERVICE>_DB_PORT` (e.g. `ORDER_DB_PORT`).

## API

### Order Service (`http://localhost:8081`)

| Method | Path | Description |
|---|---|---|
| `POST` | `/orders` | Creates a `PENDING` order and starts the saga (`ReserveStockCommand` via the outbox). Returns `201` with a `Location` header |
| `GET` | `/orders/{id}` | Returns the order with its items and status; `trackingNumber` is present once the order is `CONFIRMED` |

```bash
curl -i -X POST http://localhost:8081/orders -H 'Content-Type: application/json' -d '{
  "customerId": "11111111-1111-1111-1111-111111111111",
  "items": [{"productId": "22222222-2222-2222-2222-222222222222", "quantity": 2}]
}'
```

Unit prices and the currency come from inventory (gRPC `ProductService.GetProducts`), not from the request.
An unknown product, insufficient stock or mixed currencies return `422`; an unreachable inventory returns `503`.
The stock check is a fast pre-check: the saga's stock reservation remains the final decision.

With all four services running, the saga drives the order through the happy path:
`StockReserved → ProcessPaymentCommand`, `PaymentCompleted → CreateShipmentCommand`,
`ShipmentCreated → CONFIRMED` plus an `OrderConfirmed` event on `order.order-confirmed.event.v1`.

### Inventory Service (`http://localhost:8082`)

| Method | Path | Description |
|---|---|---|
| `GET` | `/products` | Lists products with price and available stock. Paged: `page`, `size` (default `20`), `sort` (default `sku`) |

```bash
curl -i 'http://localhost:8082/products?page=0&size=20&sort=sku'
```

The database is seeded with sample products (EUR). Their ids are fixed, so the order example above
(`22222222-…`, `33333333-…`) refers to real products; `SKU-WEBCAM` (`66666666-…`) has no stock.

Three demo products trigger the mock payment provider, which reacts to the cents of the order total:

| Product | Price | Example order | Outcome |
|---|---|---|---|
| `SKU-USB-CABLE` (`77777777-…`) | `3.01` | 1 × cable (total `3.01`) | payment declined → `ReleaseStock` → `CANCELLED` |
| `SKU-ADAPTER` (`88888888-…`) | `7.02` | 1 × adapter (total `7.02`) | payment approved after a delay → `CONFIRMED` |
| `SKU-CHARGER` (`99999999-…`) | `15.03` | 1 × charger + 10 × keyboard (11 items, total `120.03`) | shipment fails (over 10 items) → refund fails → `CANCELLATION_FAILED` |

An order of more than 10 items without a demo product (e.g. 11 × keyboard) shows the full
`ShipmentFailed → RefundPayment → ReleaseStock → CANCELLED` compensation.

The same lookup is served over gRPC on port `9082` (server reflection is enabled):

```bash
grpcurl -plaintext -d '{"product_ids": ["22222222-2222-2222-2222-222222222222"]}' \
  localhost:9082 orderfulfillment.inventory.v1.ProductService/GetProducts
```

Errors are returned as RFC 7807 `application/problem+json`; validation errors list the failing fields in `errors`.
An unknown `sort` property returns `400`.

### Postman

Import `postman/order-fulfillment-saga.postman_collection.json` and `postman/local.postman_environment.json`,
then select the `order-fulfillment-saga (local)` environment. **Create Order** stores the new id in `orderId`
for **Get Order**. **Create Order - insufficient stock** shows the `422` stock pre-check. **List Products** shows
the seeded products and their stock.
