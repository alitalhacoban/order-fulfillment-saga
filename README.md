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

Planned: `api-gateway`, `notification-service`, and the shared modules `common-events`, `common-messaging`, `grpc-contracts`.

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

_TBD (step 0.2 adds `docker-compose.yml`)._
