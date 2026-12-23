# order-fulfillment-saga

An order fulfillment system built with microservices. A user places an order, stock is reserved,
payment is taken and shipping is started, all coordinated as a distributed transaction with the
**Saga Orchestration** pattern.

> **Status: work in progress.** Done: the four business services, the saga orchestrator with compensation
> and timeouts, transactional outbox and inbox, Kafka retry with dead letter topics, the gRPC price/stock
> lookup, `api-gateway` routing, JWT security with Keycloak, and `notification-service`. Planned: architecture diagram.

## Goals

- Saga orchestration with compensation flows
- Reliable messaging with the **Transactional Outbox** and **Inbox (idempotent consumer)** patterns
- Event-driven communication over Kafka, synchronous queries over gRPC

## Services

| Service | Responsibility |
|---|---|
| `api-gateway` | Single entry point, routes requests to the services |
| `order-service` | Order lifecycle and the saga orchestrator |
| `inventory-service` | Products, stock reservation and release |
| `payment-service` | Mock payment and refund |
| `shipping-service` | Shipment creation and cancellation |
| `notification-service` | Customer notifications for confirmed and cancelled orders |

Shared modules:

| Module | Content |
|---|---|
| `common-events` | Kafka message contracts: metadata, envelope, header names, topic names |
| `grpc-contracts` | gRPC `.proto` definitions and generated stubs (inventory `ProductService`) |

Outbox and inbox infrastructure is not shared: each service keeps its own copy in its `messaging` package.
`notification-service` only consumes events, so it has an inbox but no outbox.

## Messaging Conventions

- **Topics:** one topic per message type, `<owner-service>.<message-name>.<command|reply|event>.v<N>`
  (e.g. `inventory.reserve-stock.command.v1`, `inventory.stock-reserved.reply.v1`). The owner of a command
  topic is the service that executes it; reply and event topics belong to the producing service.
  All names live in `Topics` (`common-events`).
- **Headers:** `messageId` (UUID), `correlationId` (UUID, the order id), `eventType` (plain contract name such as
  `ReserveStockCommand`), `occurredAt` (ISO-8601 UTC). All values are UTF-8 strings.
- **Value:** the payload alone, as a JSON string.
- **Key:** the order id, so all messages of one order stay ordered within a partition.

## Saga

The orchestrator lives in `order-service` (`saga` package). It is stateless: the saga state is the order's
`status`, and every transition is also recorded in `order_status_history` (with a reason for cancellations).
Commands are written to the outbox in the same transaction as the status change.

```
POST /orders
  → PENDING          → ReserveStockCommand   → inventory
  ← StockReserved    → STOCK_RESERVED        → ProcessPaymentCommand → payment
  ← PaymentCompleted → PAID                  → CreateShipmentCommand → shipping
  ← ShipmentCreated  → CONFIRMED             + OrderConfirmed event
```

Order statuses: `PENDING`, `STOCK_RESERVED`, `PAID`, `CONFIRMED`, `CANCELLING`, `CANCELLED`,
`CANCELLATION_FAILED`. `CONFIRMED`, `CANCELLED` and `CANCELLATION_FAILED` are final.

### Compensation

| Failure | Compensation | Final status |
|---|---|---|
| `StockReservationFailed` | — | `CANCELLED` |
| `PaymentFailed` | `ReleaseStockCommand` | `CANCELLED` |
| `ShipmentFailed` | `RefundPaymentCommand` → `ReleaseStockCommand` | `CANCELLED` |
| `PaymentRefundFailed` (during compensation) | stops; stock stays reserved | `CANCELLATION_FAILED` (manual intervention) |

While compensating, the order is `CANCELLING`; the next compensation step follows from the reply type
(`PaymentRefunded` → release stock, `StockReleased` → `CANCELLED`).

### Notifications

The orchestrator publishes `OrderConfirmed` and `OrderCancelled` events through the outbox. `notification-service`
consumes them, stores one row per order and type in the `notification` table and logs the message; no real e-mail is
sent. `CANCELLATION_FAILED` produces no event, since it needs manual intervention.

### Timeouts

`SagaTimeoutChecker` cancels orders stuck in `PENDING`, `STOCK_RESERVED` or `PAID` longer than
`saga.timeout.step-timeout` (default `60s`). The order moves to `CANCELLING` and compensation starts from the
step it was waiting on:

| Stuck in | First compensation |
|---|---|
| `PENDING` | `ReleaseStockCommand` |
| `STOCK_RESERVED` | `RefundPaymentCommand` → `ReleaseStockCommand` |
| `PAID` | `CancelShipmentCommand` → `RefundPaymentCommand` → `ReleaseStockCommand` |

Since topics do not guarantee ordering between each other, a successful reply may arrive after the order was
cancelled. In that case the orchestrator sends the matching compensation again (`StockReserved` → release,
`PaymentCompleted` → refund, `ShipmentCreated` → cancel shipment) and leaves the status unchanged.
All compensation commands are idempotent, so repeating them is safe.

## Reliability

- **Transactional outbox:** business data and outgoing messages are written in the same transaction; services
  never publish to Kafka directly. A polling publisher (`@Scheduled`, `SELECT ... FOR UPDATE SKIP LOCKED`, safe
  with several instances) sends them with `acks=all` and an idempotent producer. Failed sends are retried with
  exponential backoff (1s doubling up to 60s); after 15 attempts (about 9–10 minutes) the message becomes
  `FAILED` and is no longer retried. Recovery is a manual SQL step, see
  [docs/outbox-failed-recovery.md](docs/outbox-failed-recovery.md) (in Turkish).
- **Inbox (idempotent consumer):** delivery is at-least-once. Each consumer records the `messageId` in
  `inbox_message` in the same transaction as its work, so duplicates are skipped. Commands repeated with a new
  `messageId` (e.g. a second `ProcessPaymentCommand` for the same order) return the stored result instead of
  acting twice.
- **Consumer retry and DLT:** a failing message is retried 3 times (1s, 2s, 4s) and then published to
  `<topic>-dlt`. Malformed messages (`InvalidMessageException`) go to the DLT without retries.
- **Cleanup:** `MessageCleanupJob` deletes `PUBLISHED` outbox and processed inbox rows older than 7 days, in
  batches. `PENDING` and `FAILED` rows are never deleted.
- **Concurrency:** stock reservation locks products with `SELECT ... FOR UPDATE` in id order (all-or-nothing),
  so parallel orders for the same product never oversell or deadlock.

### Configuration

Defaults from `application.properties`:

| Property | Default | Services |
|---|---|---|
| `outbox.publisher.poll-interval` / `batch-size` | `1s` / `100` | all except notification |
| `outbox.publisher.max-attempts` | `15` | all except notification |
| `outbox.publisher.retry-initial-delay` / `retry-max-delay` | `1s` / `60s` | all except notification |
| `outbox.publisher.send-timeout` | `10s` | all except notification |
| `message.cleanup.interval` / `retention` / `batch-size` | `1m` / `7d` / `1000` | all |
| `saga.timeout.step-timeout` / `check-interval` / `batch-size` | `60s` / `10s` / `100` | order |
| `payment.mock.delay` | `5s` | payment |
| `shipping.max-items-per-shipment` | `10` | shipping |

## Tech Stack

Java 21, Spring Boot 4.1, Maven (multi-module), PostgreSQL (database per service), Liquibase,
Spring Data JPA, Apache Kafka (KRaft), Spring gRPC, Spring Cloud Gateway (WebMVC, Spring Cloud 2025.1), JUnit 5,
Mockito, Testcontainers, Keycloak, Docker Compose.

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
| `notification-db` | `localhost:5437` | |
| Keycloak | http://localhost:8180 | Admin console account in `.env` |

If your `.env` is older than `.env.example`, copy the missing `NOTIFICATION_DB_*` and `KEYCLOAK_*` lines from it.

Stop with `docker compose down` (data is kept in named volumes); add `-v` to wipe all data.

### Keycloak

The `order-fulfillment` realm is imported from `keycloak/order-fulfillment-realm.json` with a `postman` client and a
demo user `customer` (password: `KEYCLOAK_DEMO_PASSWORD` in `.env`). The user's id, and so the token's `sub`, equals
the `customerId` of the orders they create. Tokens expire after 5 minutes.

```bash
set -a; . ./.env; set +a
TOKEN=$(curl -s http://localhost:8180/realms/order-fulfillment/protocol/openid-connect/token \
  -d grant_type=password -d client_id=postman -d username=customer --data-urlencode "password=$KEYCLOAK_DEMO_PASSWORD" \
  | sed -E 's/.*"access_token":"([^"]+)".*/\1/')
```

The password grant is only meant for this local client. Keycloak has no volume: the realm file is the source of
truth, and changes made in the admin console are lost when the container is recreated. Apply changes to the realm
file or the passwords with:

```bash
docker compose up -d --force-recreate --wait keycloak
```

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
| `api-gateway` | `8080` | |
| `order-service` | `8081` | |
| `inventory-service` | `8082` | `9082` (override with `GRPC_SERVER_PORT`) |
| `payment-service` | `8083` | |
| `shipping-service` | `8084` | |
| `notification-service` | `8085` | |

`api-gateway` has no database and does not read `.env`. Its targets default to the ports above; override them with
`ORDER_SERVICE_URL` / `INVENTORY_SERVICE_URL`. `api-gateway` and `order-service` accept tokens issued by
`http://localhost:8180/realms/order-fulfillment`; override it with `KEYCLOAK_ISSUER_URI`.

`order-service` calls inventory over gRPC at `localhost:9082` by default; override with `INVENTORY_GRPC_HOST` /
`INVENTORY_GRPC_PORT`. Inventory must be running to create orders.

Real environment variables take precedence over `.env`. The host and port default to the Compose mapping
and can be overridden with `<SERVICE>_DB_HOST` / `<SERVICE>_DB_PORT` (e.g. `ORDER_DB_PORT`).

## API

Clients use the gateway at `http://localhost:8080`:

| Path | Service | Access |
|---|---|---|
| `/orders/**` | `order-service` | Access token required |
| `/products/**` | `inventory-service` | `GET` is public |

Send the token as `Authorization: Bearer <token>` (see [Keycloak](#keycloak)). A missing or invalid token returns
`401`; `503` means the signing keys could not be loaded from Keycloak. Both the gateway and `order-service`
validate the token, so calling port `8081` directly needs one as well. The other services do not check tokens.

Paths and service responses, including errors, pass through unchanged. The gateway itself returns `503` when a
service is unreachable (connect timeout `2s`), `504` when it does not respond within `10s` and `404` for an unknown
path (`401` without a token), all as `application/problem+json`. It never retries, since repeating `POST /orders` could create a second
order; after a `504` the order may already have been created.

### Order Service

| Method | Path | Description |
|---|---|---|
| `POST` | `/orders` | Creates a `PENDING` order for the token's owner (`sub`) and starts the saga (`ReserveStockCommand` via the outbox). Returns `201` with a `Location` header |
| `GET` | `/orders/{id}` | Returns the order with its items and status; `trackingNumber` is present once the order is `CONFIRMED`. Another customer's order returns `404` |

```bash
curl -i -X POST http://localhost:8080/orders \
  -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' -d '{
  "items": [{"productId": "22222222-2222-2222-2222-222222222222", "quantity": 2}]
}'
```

Unit prices and the currency come from inventory (gRPC `ProductService.GetProducts`), not from the request.
An unknown product, insufficient stock or mixed currencies return `422`; an unreachable inventory returns `503`.
The stock check is a fast pre-check: the saga's stock reservation remains the final decision.

With the four business services running, the saga drives the order to `CONFIRMED` (with an `OrderConfirmed` event on
`order.order-confirmed.event.v1`) or, on failure, through compensation to `CANCELLED` (with an `OrderCancelled` event
on `order.order-cancelled.event.v1`) / `CANCELLATION_FAILED`; see [Saga](#saga). `GET /orders/{id}` returns whichever status the order is currently in, including `CANCELLING`.

### Inventory Service

| Method | Path | Description |
|---|---|---|
| `GET` | `/products` | Lists products with price and available stock. Paged: `page`, `size` (default `20`), `sort` (default `sku`) |

```bash
curl -i 'http://localhost:8080/products?page=0&size=20&sort=sku'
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
then select the `order-fulfillment-saga (local)` environment. All API requests go through the gateway (`gatewayUrl`).
**Get Token** stores a Keycloak access token in `accessToken`; set the `password` variable to
`KEYCLOAK_DEMO_PASSWORD` first and run it again when the token expires. The Order Service requests use that token;
**Create Order - missing token** shows the `401`.
**Create Order** stores the new id in `orderId`
for **Get Order**. **Create Order - insufficient stock** shows the `422` stock pre-check and
**Create Order - validation error** a `400` with field errors. **List Products** shows the seeded products and their
stock; **List Products - invalid sort** shows the `400` for an unknown sort property.
