# order-fulfillment-saga

An order fulfillment system built with microservices. When a user places an order, stock is reserved, payment is taken
and a shipment is created. Each step runs in a different service with its own database, and the **Saga Orchestration**
pattern keeps them consistent: if a step fails, the completed ones are undone.

**Tech stack:** Java 21, Spring Boot 4.1, Spring Cloud Gateway, Kafka, gRPC, PostgreSQL, Liquibase, Keycloak,
Testcontainers, Docker Compose

## Architecture

```mermaid
flowchart LR
    client([Client]) -->|HTTP + JWT| gateway[api-gateway]
    client -->|get token| keycloak[Keycloak]
    gateway --> order["order-service<br/>(saga orchestrator)"]
    gateway --> inventory[inventory-service]
    order -->|gRPC: price and stock| inventory

    order <-.-> kafka{{Kafka}}
    kafka <-.-> inventory
    kafka <-.-> payment[payment-service]
    kafka <-.-> shipping[shipping-service]
    kafka -.-> notification[notification-service]
```

Solid arrows are synchronous calls, dotted arrows are Kafka messages.

| Service | Responsibility | Port |
|---|---|---|
| `api-gateway` | Single entry point, routing, JWT validation | 8080 |
| `order-service` | Order lifecycle and saga orchestrator | 8081 |
| `inventory-service` | Products, stock reservation and release | 8082, gRPC 9082 |
| `payment-service` | Mock payment and refund | 8083 |
| `shipping-service` | Shipment creation and cancellation | 8084 |
| `notification-service` | Records and logs customer notifications | 8085 |

Two shared modules hold the contracts: `common-events` (Kafka messages) and `grpc-contracts` (`.proto` files).

## How It Works

The orchestrator in `order-service` sends a command, waits for the reply and decides the next step:

```mermaid
sequenceDiagram
    actor Client
    participant O as order-service
    participant I as inventory-service
    participant P as payment-service
    participant S as shipping-service
    participant N as notification-service

    Client->>O: POST /orders
    O->>I: get prices and stock (gRPC)
    I-->>O: products
    O-->>Client: 201 Created (PENDING)
    O-)I: ReserveStockCommand
    I-)O: StockReserved
    Note over O: STOCK_RESERVED
    O-)P: ProcessPaymentCommand
    P-)O: PaymentCompleted
    Note over O: PAID
    O-)S: CreateShipmentCommand
    S-)O: ShipmentCreated
    Note over O: CONFIRMED
    O-)N: OrderConfirmed
```

If a step fails, the completed steps are compensated in reverse order:

| Failure | Compensation | Final status |
|---|---|---|
| Stock reservation failed | none | `CANCELLED` |
| Payment failed | release stock | `CANCELLED` |
| Shipment failed | refund payment → release stock | `CANCELLED` |
| Refund failed | stops, needs manual intervention | `CANCELLATION_FAILED` |

An order that waits longer than 60 seconds for a reply is cancelled and compensated in the same way.

### Key Patterns

- **Transactional outbox:** a message is saved in the same transaction as the business data and published to Kafka by a
  scheduled job, so neither is lost without the other.
- **Inbox:** every consumer records the ids of processed messages, so a message delivered twice is handled once.
- **Retry and dead letter topic:** a failing message is retried, then moved to `<topic>-dlt`.
- **Pessimistic locking:** product rows are locked during reservation, so parallel orders never oversell.

## Getting Started

You need JDK 21, Docker and Postman. Run the commands from the repository root.

**1. Start the infrastructure and build**

```bash
cp .env.example .env        # first run only
docker compose up -d --wait
./mvnw package -DskipTests
```

**2. Start the services**, each in its own terminal (or run the `*Application` classes from your IDE)

```bash
java -jar inventory-service/target/inventory-service-0.0.1-SNAPSHOT.jar
java -jar order-service/target/order-service-0.0.1-SNAPSHOT.jar
java -jar payment-service/target/payment-service-0.0.1-SNAPSHOT.jar
java -jar shipping-service/target/shipping-service-0.0.1-SNAPSHOT.jar
java -jar notification-service/target/notification-service-0.0.1-SNAPSHOT.jar
java -jar api-gateway/target/api-gateway-0.0.1-SNAPSHOT.jar
```

**3. Create an order with Postman**

1. Import both files in `postman/` and select the `order-fulfillment-saga (local)` environment.
2. Set the `password` variable to `KEYCLOAK_DEMO_PASSWORD` from `.env`.
3. Send **Get Token** (valid for 5 minutes), **Create Order**, then **Get Order**. The status becomes `CONFIRMED` within
   a few seconds.

You can watch the messages in Kafka UI at http://localhost:8090.

**Stop:** end the services with `Ctrl+C` and run `docker compose down`. Add `-v` to also delete all local data.

**Run the tests:** `./mvnw clean verify` (Docker must be running).

## API

All requests go through the gateway at `http://localhost:8080`.

| Endpoint | Description | Token |
|---|---|---|
| `GET /products` | Lists products with price and stock (paged) | No |
| `POST /orders` | Creates an order and starts the saga | Yes |
| `GET /orders/{id}` | Returns your order with its current status | Yes |

## Demo Scenarios

After **Get Token**, run the **Demo Scenarios** folder in Postman to see each outcome:

| Scenario | Trigger | Final status |
|---|---|---|
| Happy path | Regular order | `CONFIRMED` |
| Delayed payment | Order total ends with `.02` | `CONFIRMED` |
| Payment declined | Order total ends with `.01` | `CANCELLED` |
| Shipment failed | More than 10 items | `CANCELLED` |
| Refund failed | More than 10 items, total ends with `.03` | `CANCELLATION_FAILED` |

To see the timeout, stop `payment-service` and create an order. After about a minute it becomes `CANCELLING`; start the
service again and it becomes `CANCELLED`.

The refund scenario keeps its stock reserved. If orders start returning `422`, reset the data with
`docker compose down -v` and start again.
