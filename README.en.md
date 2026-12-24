# VyshMarket

![.NET](https://img.shields.io/badge/.NET-9.0-512BD4?style=flat-square&logo=dotnet)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-4169E1?style=flat-square&logo=postgresql&logoColor=white)
![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-3.9-231F20?style=flat-square&logo=apachekafka)
![Docker Compose](https://img.shields.io/badge/Docker%20Compose-ready-2496ED?style=flat-square&logo=docker&logoColor=white)

A microservices backend system for order and payment processing with asynchronous communication via Apache Kafka, data isolation following the Database-per-Service pattern, and guaranteed message delivery and balance deduction powered by **Transactional Outbox** and **Transactional Inbox**.

## Key Features

- **Single entry point (`ApiGateway`)** built with YARP, handling only request routing to internal services.
- **Data isolation:** `OrdersService` and `PaymentsService` each have their own PostgreSQL database with no direct synchronous calls between them.
- **Transactional Outbox and Inbox:** prevent event loss between the database and the message broker on crashes, ensuring `at-least-once` delivery and `effectively exactly once` processing semantics.
- **Concurrency-safe balance updates:** deposits and withdrawals run as atomic SQL updates checking the remaining balance and enforced by a database constraint (`Balance >= 0`).
- **One-command startup:** all infrastructure and services spin up via `docker compose`.

## Tech Stack

| Category | Technologies |
| :--- | :--- |
| Platform and API | .NET 9, ASP.NET Core Minimal APIs, YARP (`Yarp.ReverseProxy`) |
| Databases and ORM | PostgreSQL 16, Entity Framework Core (`Npgsql`) |
| Message Broker | Apache Kafka (KRaft), `Confluent.Kafka` |
| API Documentation | Swagger (`Swashbuckle.AspNetCore`), Postman Collection v2.1 |
| Containerization | Docker, Docker Compose, Kafka UI |

## Architecture

```mermaid
flowchart LR
    Client["Client"] -->|"HTTP :5246"| Gateway["API Gateway (YARP)"]

    Gateway -->|"/api/orders/*"| Orders["OrdersService (:5265)"]
    Gateway -->|"/api/accounts/*"| Payments["PaymentsService (:5178)"]

    Orders <-->|"orders, outbox_messages"| OrdersDb[("PostgreSQL orders_db")]
    Payments <-->|"accounts, inbox_messages, outbox_messages"| PaymentsDb[("PostgreSQL payments_db")]

    Orders -->|"Outbox: payment-requests"| Kafka["Kafka (:9092)"]
    Kafka -->|"Inbox: payment-requests"| Payments

    Payments -->|"Outbox: payment-results"| Kafka
    Kafka -->|"Status update: payment-results"| Orders
```

### Solution Structure

| Project | Purpose |
| :--- | :--- |
| `src/ApiGateway` | Reverse proxy on YARP routing `/api/orders/*` and `/api/accounts/*` |
| `src/OrdersService` | Order management, payment task publishing (Outbox), and order status updates |
| `src/PaymentsService` | Account management, idempotent payment processing (Inbox), and result publishing (Outbox) |
| `src/Contracts` | Shared event contracts (`OrderPaymentRequestedEvent`, `OrderPaymentResultEvent`) and topic names |

## Reliability and Payment Lifecycle

All account operations and order queries are synchronous. Creating an order triggers an asynchronous payment flow:

1. **Order creation (`OrdersService`):** within a single database transaction, the order with status `NEW` is saved to `orders` and the payment event is written to `outbox_messages`. The client receives an immediate response without waiting for payment completion.
2. **Task publishing (`OutboxPublisherWorker`):** a background worker reads unpublished rows from `outbox_messages`, sends them to Kafka (`payment-requests`, `Acks = All`, `EnableIdempotence = true`), and sets `ProcessedAt` after broker acknowledgment.
3. **Consumption and deduplication (`PaymentRequestConsumerWorker`):** reads `payment-requests` with auto-commit disabled (`EnableAutoCommit = false`), stores the task in `inbox_messages`, and commits the offset only after the PostgreSQL insert succeeds. Unique constraints on `MessageId` and `OrderId` reject any duplicates at the database level.
4. **Balance deduction (`InboxProcessorWorker`):** inside a single transaction, runs an atomic SQL update checking `Balance >= Amount`, marks the `inbox_messages` record as processed, and writes the outcome (`IsSuccess = true/false`) to its own `outbox_messages`.
5. **Order finalization (`PaymentResultConsumerWorker`):** `PaymentsService` publishes the result to `payment-results`, and `OrdersService` idempotently transitions the order from `NEW` to `FINISHED` or `CANCELLED` before committing the offset.

## API

All requests go through API Gateway (`http://localhost:5246`):

| Service | Method & Path | Description |
| :--- | :--- | :--- |
| Payments | `POST /api/accounts` | Create an account by `userId` (at most one account per user) |
| Payments | `POST /api/accounts/{userId}/top-up` | Atomically top up an account balance |
| Payments | `GET /api/accounts/{userId}` | Get the current account balance |
| Orders | `POST /api/orders` | Create an order (`NEW`) and start asynchronous payment |
| Orders | `GET /api/orders?userId={userId}` | List orders (optionally filtered by user) |
| Orders | `GET /api/orders/{orderId}` | Check the current status of an order (`NEW`, `FINISHED`, `CANCELLED`) |

## Quick Start

### Prerequisites

- Docker and Docker Compose

### Run

```bash
git clone <repository-url>
cd VyshMarket
docker compose up -d --build
```

Once started, the following endpoints are available:

| Service | URL |
| :--- | :--- |
| API Gateway | `http://localhost:5246` |
| Swagger UI (OrdersService) | `http://localhost:5265/swagger` |
| Swagger UI (PaymentsService) | `http://localhost:5178/swagger` |
| Kafka UI | `http://localhost:8085` |

To quickly test all scenarios (including failure cases), import the Postman collection `VyshMarket.postman_collection.json` located in the repository root.

<details>
<summary>Example flow using curl</summary>

```bash
# 1. Create an account and top up with 1000
curl -X POST http://localhost:5246/api/accounts \
  -H "Content-Type: application/json" \
  -d '{"userId":"user-1"}'

curl -X POST http://localhost:5246/api/accounts/user-1/top-up \
  -H "Content-Type: application/json" \
  -d '{"amount":1000}'

# 2. Create an order for 300 (processed asynchronously via Kafka)
curl -X POST http://localhost:5246/api/orders \
  -H "Content-Type: application/json" \
  -d '{"userId":"user-1","amount":300,"description":"Item"}'

# 3. After 1-2 seconds, check order status (FINISHED) and remaining balance (700)
curl "http://localhost:5246/api/orders?userId=user-1"
curl http://localhost:5246/api/accounts/user-1
```

</details>
