# VyshMarket

Проект из двух микросервисов (OrdersService и PaymentsService), API Gateway и асинхронной обработки оплаты через Kafka.

## Состав системы

- `VyshMarket.ApiGateway` (порт `5246`) - единая точка входа на базе YARP, только маршрутизация запросов в нужный сервис.
- `VyshMarket.OrdersService` (порт `5265`) - создание заказов, просмотр списка заказов и статуса отдельного заказа. Своя БД PostgreSQL (`orders_db`, порт `5432`).
- `VyshMarket.PaymentsService` (порт `5178`) - создание счета (не более одного на пользователя), пополнение счета и просмотр баланса. Своя БД PostgreSQL (`payments_db`, порт `5433`).
- `VyshMarket.Contracts` - общие события для Kafka (`OrderPaymentRequestedEvent`, `OrderPaymentResultEvent`) и константы имен топиков.
- `Kafka` (порт `9092`, также был добавлен веб-интерфейс `Kafka UI` на порту `8085` для того чтобы удобнее было смотреть внутренности самой Kafka) - брокер сообщений с топиками `payment-requests` и `payment-results`.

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

## Запуск

Поднять всю систему в Docker:

```bash
docker compose up -d --build
```

После запуска:
- API Gateway: `http://localhost:5246`
- Swagger OrdersService: `http://localhost:5265/swagger`
- Swagger PaymentsService: `http://localhost:5178/swagger`
- Kafka UI: `http://localhost:8085`

Для проверки всех эндпоинтов в корне лежит Postman-коллекция `VyshMarket.postman_collection.json` (настроена на порт `5246`).

## Сценарий взаимодействия

Все операции со счетами и просмотр заказов работают синхронно через HTTP. Асинхронно запускается только оплата при создании заказа:

1. Клиент отправляет `POST /api/orders` на API Gateway. Запрос уходит в `OrdersService`.
2. `OrdersService` в одной транзакции сохраняет заказ со статусом `NEW` в таблицу `orders` и задачу на оплату в `outbox_messages`, после чего сразу отвечает клиенту.
3. Фоновый воркер `OutboxPublisherWorker` в `OrdersService` вычитывает неотправленные задачи из `outbox_messages`, отправляет событие в топик `payment-requests` и помечает запись обработанной.
4. `PaymentRequestConsumerWorker` в `PaymentsService` читает сообщение из `payment-requests`, сохраняет его в `inbox_messages` и только после этого подтверждает offset в Kafka.
5. `InboxProcessorWorker` в `PaymentsService` берет задачу из `inbox_messages` и в одной транзакции пытается списать сумму со счета:
   - если счет есть и денег достаточно, баланс уменьшается, формируется событие с `IsSuccess = true`;
   - если счета нет или средств не хватает, формируется событие с `IsSuccess = false`.
   Результат пишется в `outbox_messages` сервиса платежей, а запись в `inbox_messages` помечается обработанной.
6. `OutboxPublisherWorker` в `PaymentsService` отправляет результат в топик `payment-results`.
7. `PaymentResultConsumerWorker` в `OrdersService` читает результат из `payment-results`, переводит заказ из `NEW` в `FINISHED` или `CANCELLED` и затем подтверждает offset в Kafka.

## Паттерны отказоустойчивости

### Transactional Outbox (OrdersService и PaymentsService)

Нельзя сделать общую транзакцию между PostgreSQL и Kafka. Если сначала сохранить заказ в БД, а потом отдельно отправить сообщение в брокер, падение сервиса между этими двумя шагами приведет к потере события (заказ навсегда останется в `NEW`).

Поэтому бизнес-данные и исходящее событие сохраняются вместе в одной локальной транзакции БД (в таблицу `outbox_messages`). Отдельный фоновый воркер отправляет сообщения в Kafka с `Acks = All` и `EnableIdempotence = true`, а отметку `ProcessedAt` ставит только после подтверждения от брокера.

### Transactional Inbox (PaymentsService)

Чтобы не потерять задачу на оплату при сбое потребителя, в Kafka отключен автокоммит (`EnableAutoCommit = false`). Consumer сначала записывает сообщение в таблицу `inbox_messages`, и только после успешного сохранения в PostgreSQL вызывает `Commit` для offset. Это дает гарантию доставки at-least-once: если сервис упадет до записи в БД, Kafka отдаст сообщение повторно.

### Семантика effectively exactly once и защита от гонок

Повторная доставка сообщения возможна как при сбое до коммита offset, так и при повторной отправке из Outbox. Чтобы деньги не списались дважды и баланс не сломался при параллельной нагрузке:

- **Дедупликация в Inbox:** в таблице `inbox_messages` первичный ключ стоит на `MessageId`, а также задан уникальный индекс по `OrderId`. При получении дубля PostgreSQL возвращает ошибку уникальности, consumer просто игнорирует дубликат и сдвигает offset.
- **Атомарное обновление баланса:** списание делается одним SQL-запросом с проверкой условия `Balance >= Amount` (через `ExecuteUpdateAsync`), а пополнение - запросом `Balance = Balance + Amount`. Дополнительно в БД стоит ограничение `Balance >= 0`. Благодаря этому параллельные запросы к одному счету не перезатирают друг друга и не уводят счет в минус.
- **Идемпотентное обновление заказа:** в `OrdersService` статус обновляется условием `WHERE Id = @orderId AND Status = 'NEW'`, поэтому повторное событие о результате оплаты ничего не изменит.

## Проверка через curl

Создать счет и пополнить его:

```bash
curl -X POST http://localhost:5246/api/accounts \
  -H "Content-Type: application/json" \
  -d '{"userId":"user-1"}'

curl -X POST http://localhost:5246/api/accounts/user-1/top-up \
  -H "Content-Type: application/json" \
  -d '{"amount":1000}'
```

Создать заказ и через 1-2 секунды проверить его статус и баланс:

```bash
curl -X POST http://localhost:5246/api/orders \
  -H "Content-Type: application/json" \
  -d '{"userId":"user-1","amount":300,"description":"Товар"}'

curl "http://localhost:5246/api/orders?userId=user-1"
curl http://localhost:5246/api/accounts/user-1
```
