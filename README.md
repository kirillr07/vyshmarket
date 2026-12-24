# VyshMarket

![.NET](https://img.shields.io/badge/.NET-9.0-512BD4?style=flat-square&logo=dotnet)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-4169E1?style=flat-square&logo=postgresql&logoColor=white)
![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-3.9-231F20?style=flat-square&logo=apachekafka)
![Docker Compose](https://img.shields.io/badge/Docker%20Compose-ready-2496ED?style=flat-square&logo=docker&logoColor=white)

Микросервисная backend-система для обработки заказов и платежей с асинхронным взаимодействием через Apache Kafka, изоляцией данных по принципу Database-per-Service и гарантией доставки и списания средств на базе паттернов **Transactional Outbox** и **Transactional Inbox**.

## Ключевые особенности

- **Единая точка входа (`ApiGateway`)** на базе YARP, выполняющая только маршрутизацию запросов к внутренним сервисам.
- **Изоляция данных:** у `OrdersService` и `PaymentsService` собственные базы данных PostgreSQL, прямое синхронное взаимодействие между сервисами отсутствует.
- **Transactional Outbox и Inbox:** исключают потерю событий между БД и брокером при сбоях, обеспечивая доставку `at-least-once` и обработку с семантикой `effectively exactly once`.
- **Защита баланса от гонок (Concurrency-safe):** списание и пополнение выполняются атомарными SQL-обновлениями с проверкой остатка и ограничением на уровне БД (`Balance >= 0`).
- **Готовый запуск в один клик:** вся инфраструктура и сервисы поднимаются через `docker compose`.

## Стек технологий

| Категория | Технологии |
| :--- | :--- |
| Платформа и API | .NET 9, ASP.NET Core Minimal APIs, YARP (`Yarp.ReverseProxy`) |
| Базы данных и ORM | PostgreSQL 16, Entity Framework Core (`Npgsql`) |
| Брокер сообщений | Apache Kafka (KRaft), `Confluent.Kafka` |
| Документация API | Swagger (`Swashbuckle.AspNetCore`), Postman Collection v2.1 |
| Контейнеризация | Docker, Docker Compose, Kafka UI |

## Архитектура

```mermaid
flowchart LR
    Client["Клиент"] -->|"HTTP :5246"| Gateway["API Gateway (YARP)"]

    Gateway -->|"/api/orders/*"| Orders["OrdersService (:5265)"]
    Gateway -->|"/api/accounts/*"| Payments["PaymentsService (:5178)"]

    Orders <-->|"orders, outbox_messages"| OrdersDb[("PostgreSQL orders_db")]
    Payments <-->|"accounts, inbox_messages, outbox_messages"| PaymentsDb[("PostgreSQL payments_db")]

    Orders -->|"Outbox: payment-requests"| Kafka["Kafka (:9092)"]
    Kafka -->|"Inbox: payment-requests"| Payments

    Payments -->|"Outbox: payment-results"| Kafka
    Kafka -->|"Обновление статуса: payment-results"| Orders
```

### Структура решения

| Проект | Назначение |
| :--- | :--- |
| `src/ApiGateway` | Reverse proxy на YARP, маршрутизирует `/api/orders/*` и `/api/accounts/*` |
| `src/OrdersService` | Управление заказами, публикация задач на оплату (Outbox) и обновление статусов |
| `src/PaymentsService` | Управление счетами, идемпотентный прием платежей (Inbox) и публикация результатов (Outbox) |
| `src/Contracts` | Общие контракты событий (`OrderPaymentRequestedEvent`, `OrderPaymentResultEvent`) и имена топиков |

## Надежность и жизненный цикл оплаты

Все операции со счетами и чтение заказов выполняются синхронно. Создание заказа инициирует асинхронный процесс автооплаты:

1. **Создание заказа (`OrdersService`):** в одной транзакции БД сохраняется заказ со статусом `NEW` в таблицу `orders` и событие оплаты в `outbox_messages`. Клиент сразу получает ответ, не дожидаясь списания средств.
2. **Публикация задачи (`OutboxPublisherWorker`):** фоновый воркер вычитывает неотправленные записи из `outbox_messages`, отправляет в Kafka (`payment-requests`, `Acks = All`, `EnableIdempotence = true`) и фиксирует `ProcessedAt` после подтверждения брокера.
3. **Прием и дедупликация (`PaymentRequestConsumerWorker`):** читает `payment-requests` с отключенным автокоммитом (`EnableAutoCommit = false`), сохраняет задачу в `inbox_messages` и коммитит offset только после записи в PostgreSQL. Уникальные ключи по `MessageId` и `OrderId` отсекают любые дубли на уровне БД.
4. **Списание средств (`InboxProcessorWorker`):** в одной транзакции выполняет атомарный SQL-запрос с проверкой `Balance >= Amount`, отмечает запись в `inbox_messages` обработанной и кладет итог (`IsSuccess = true/false`) в свой `outbox_messages`.
5. **Финализация заказа (`PaymentResultConsumerWorker`):** `PaymentsService` публикует результат в `payment-results`, а `OrdersService` идемпотентно переводит заказ из `NEW` в `FINISHED` или `CANCELLED`, после чего коммитит offset.

## API

Все запросы принимаются через API Gateway (`http://localhost:5246`):

| Сервис | Метод и путь | Описание |
| :--- | :--- | :--- |
| Payments | `POST /api/accounts` | Создать счет по `userId` (не более одного счета на пользователя) |
| Payments | `POST /api/accounts/{userId}/top-up` | Атомарно пополнить баланс счета |
| Payments | `GET /api/accounts/{userId}` | Получить текущий баланс счета |
| Orders | `POST /api/orders` | Создать заказ (`NEW`) и запустить асинхронную оплату |
| Orders | `GET /api/orders?userId={userId}` | Получить список заказов (опционально с фильтром по пользователю) |
| Orders | `GET /api/orders/{orderId}` | Проверить текущий статус заказа (`NEW`, `FINISHED`, `CANCELLED`) |

## Быстрый старт

### Требования

- Docker и Docker Compose

### Запуск

```bash
git clone <url-репозитория>
cd VyshMarket
docker compose up -d --build
```

После запуска доступны следующие сервисы:

| Сервис | Адрес |
| :--- | :--- |
| API Gateway | `http://localhost:5246` |
| Swagger UI (OrdersService) | `http://localhost:5265/swagger` |
| Swagger UI (PaymentsService) | `http://localhost:5178/swagger` |
| Kafka UI | `http://localhost:8085` |

Для быстрого тестирования всех сценариев (включая негативные кейсы) в корне репозитория находится коллекция `VyshMarket.postman_collection.json`.

<details>
<summary>Пример проверки сценария через curl</summary>

```bash
# 1. Создать счет и пополнить на 1000
curl -X POST http://localhost:5246/api/accounts \
  -H "Content-Type: application/json" \
  -d '{"userId":"user-1"}'

curl -X POST http://localhost:5246/api/accounts/user-1/top-up \
  -H "Content-Type: application/json" \
  -d '{"amount":1000}'

# 2. Создать заказ на 300 (асинхронно спишется через Kafka)
curl -X POST http://localhost:5246/api/orders \
  -H "Content-Type: application/json" \
  -d '{"userId":"user-1","amount":300,"description":"Товар"}'

# 3. Через 1-2 секунды проверить статус заказа (FINISHED) и остаток (700)
curl "http://localhost:5246/api/orders?userId=user-1"
curl http://localhost:5246/api/accounts/user-1
```

</details>
