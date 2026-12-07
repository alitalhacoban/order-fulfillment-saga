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

Planned: `api-gateway`, `notification-service`, and the shared module `grpc-contracts`.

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

| Service | HTTP port |
|---|---|
| `order-service` | `8081` |
| `inventory-service` | `8082` |
| `payment-service` | `8083` |
| `shipping-service` | `8084` |

Port `8080` is reserved for the planned `api-gateway`.

Real environment variables take precedence over `.env`. The host and port default to the Compose mapping
and can be overridden with `<SERVICE>_DB_HOST` / `<SERVICE>_DB_PORT` (e.g. `ORDER_DB_PORT`).
