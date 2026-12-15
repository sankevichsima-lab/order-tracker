# Order & Fulfillment Tracker

[![CI](https://github.com/sankevichsima-lab/order-tracker/actions/workflows/ci.yml/badge.svg)](https://github.com/sankevichsima-lab/order-tracker/actions/workflows/ci.yml)
![Go Version](https://img.shields.io/badge/Go-1.26+-00ADD8?logo=go&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-4169E1?logo=postgresql&logoColor=white)
![Kafka](https://img.shields.io/badge/Apache%20Kafka-3.8%20(KRaft)-231F20?logo=apachekafka&logoColor=white)
![gRPC](https://img.shields.io/badge/gRPC-Protobuf-244C5A)

Event-driven order processing and fulfillment tracking platform built in **Go**. The system manages the full order lifecycle—from order creation and sensitive payload encryption to asynchronous Kafka event processing, deterministic inventory reservation in PostgreSQL, and idempotent order state transitions.

---

## Architecture & Event Flow

The repository is structured as a Go monorepo separating service entry points (`cmd/`), domain and infrastructure packages (`internal/`), Protobuf contracts (`api/proto/`), SQL migrations (`migrations/`), and deployment manifests (`deployments/`).

```text
+-------------------+       order.created        +-------------------+
|                   | -------------------------> |                   |
|   order-service   |                            |   Apache Kafka    |
|  (Order Lifecycle |       order.cancelled      |   3.8 (KRaft)     |
|   & AES-256-GCM)  | -------------------------> |                   |
+-------------------+                            +---------+---------+
          |                                                |
          | gRPC (CheckAndReserve /                        | consume events
          |       ReleaseReservation)                      v
          v                                      +---------+---------+
+-------------------+                            |                   |
|     inventory     | <------------------------- |fulfillment-service|
|    (gRPC Server   |   SQL TX + FOR UPDATE      | (Event Consumer,  |
|   & Stock Repo)   |   (Deadlock-safe sorting)  |  Retry & State)   |
+-------------------+                            +---------+---------+
          |                                                |
          +----------------------+-------------------------+
                                 |
                                 v
                       +-------------------+
                       |   PostgreSQL 16   |
                       |  (orders, items,  |
                       |  products, events)|
                       +-------------------+
```

### Order State Machine

All state transitions in `internal/fulfillment` are enforced via an explicit state transition table (`CanTransition`) and recorded in `order_events`:

```text
  [ NEW ] ---> [ RESERVED ] ---> [ DISPATCHED ] ---> [ DELIVERED ]
     |              |                  |
     +--------------+------------------+---> [ CANCELLED ] (terminal)
```

---

## Key Engineering Decisions

- **Idempotent Event Processing:** Duplicate Kafka deliveries (e.g., repeated `order.cancelled` or `items.reserved` events) are safely ignored without double-releasing reserved stock.
- **Deadlock Prevention on Stock Operations:** Inventory reservation (`ReservedItems`) and release (`ReleaseItems`) sort requested `product_id`s deterministically before acquiring row-level `SELECT ... FOR UPDATE` locks inside a PostgreSQL transaction.
- **Consumer Retry & Graceful Shutdown:** The Kafka consumer (`internal/fulfillment/consumer.go`) supports concurrent workers, bounded retry backoff, and clean context cancellation.
- **Data-at-Rest Encryption:** Sensitive order fields are encrypted using **AES-256-GCM** (`internal/order/crypto.go`) with a 32-byte key loaded via `AES_KEY_B64`.
- **Automated Verification:** GitHub Actions CI runs `go vet ./...`, race-enabled unit tests (`go test -race -count=1 ./...`), package builds, and multi-stage Docker image builds on every push and pull request.

---

## Tech Stack

- **Language:** Go 1.26
- **Database:** PostgreSQL 16 (`pgx/v5` connection pooling & explicit transactions)
- **Message Broker:** Apache Kafka 3.8 in **KRaft** mode (no ZooKeeper dependency)
- **RPC & Contracts:** gRPC & Protocol Buffers (`api/proto/inventory/v1`)
- **Containerization & CI:** Multi-stage `Dockerfile` (non-root `appuser`), Docker Compose, GitHub Actions

---

## Project Structure

```text
.
├── .github/workflows/ci.yml        # CI pipeline: vet, race tests, build & Docker check
├── api/proto/inventory/v1/         # Protobuf definitions and generated gRPC stubs
├── cmd/
│   ├── order-service/              # Order service entry point
│   └── fulfillment-service/        # Fulfillment Kafka consumer worker entry point
├── deployments/
│   ├── Dockerfile                  # Multi-stage static Go build (Alpine runtime)
│   ├── docker-compose.yml          # PostgreSQL 16 & Kafka KRaft local stack
│   └── .env.example                # Environment variables template
├── internal/
│   ├── events/                     # Kafka producer & typed event envelopes
│   ├── fulfillment/                # Consumer, event handlers, state machine & repo
│   ├── inventory/                  # gRPC server & transactional stock repository
│   └── order/                      # Order service, AES-256-GCM crypto & config loader
└── migrations/                     # SQL schema migrations (up / down)
```

---

## Getting Started

### 1. Prerequisites
- Go `1.26+`
- Docker & Docker Compose

### 2. Configure Environment
```bash
cp deployments/.env.example .env
```

### 3. Start Infrastructure (PostgreSQL & Kafka KRaft)
```bash
docker compose -f deployments/docker-compose.yml up -d
```

### 4. Apply Database Migrations
```bash
psql "postgres://order_user:order_password@localhost:5432/order_tracker?sslmode=disable" \
  -f migrations/000001_init_schema.up.sql
```

### 5. Build & Run Services
```bash
# Run Order Service
go run ./cmd/order-service

# Run Fulfillment Worker (in a separate terminal)
go run ./cmd/fulfillment-service
```

---

## Running Tests & Docker Build

```bash
# Run all unit tests with race detector
go test -race -count=1 ./...

# Generate coverage report for internal packages
go test -race -coverprofile=coverage.out ./internal/...
go tool cover -func=coverage.out

# Build Docker image for a specific service
docker build \
  -f deployments/Dockerfile \
  --build-arg SERVICE_NAME=order-service \
  -t order-tracker/order-service:local .
```

---
---

# Order & Fulfillment Tracker (Версия на русском)

Событийно-ориентированная система обработки заказов и отслеживания их исполнения (fulfillment) на **Go**. Проект охватывает полный жизненный цикл заказа: создание и шифрование чувствительных данных, асинхронную обработку событий через Apache Kafka, транзакционное резервирование товарных остатков в PostgreSQL и идемпотентные переходы статусов.

---

## Архитектура и поток событий

Репозиторий организован как Go-монорепозиторий с чётким разделением точек входа (`cmd/`), доменной и инфраструктурной логики (`internal/`), Protobuf-контрактов (`api/proto/`), SQL-миграций (`migrations/`) и файлов деплоя (`deployments/`).

```text
+-------------------+       order.created        +-------------------+
|                   | -------------------------> |                   |
|   order-service   |                            |   Apache Kafka    |
|  (Жизненный цикл  |       order.cancelled      |   3.8 (KRaft)     |
|   и AES-256-GCM)  | -------------------------> |                   |
+-------------------+                            +---------+---------+
          |                                                |
          | gRPC (CheckAndReserve /                        | чтение событий
          |       ReleaseReservation)                      v
          v                                      +---------+---------+
+-------------------+                            |                   |
|     inventory     | <------------------------- |fulfillment-service|
|   (gRPC-сервер    |   SQL TX + FOR UPDATE      | (Консьюмер Kafka, |
|  и складской репо)|  (Сортировка от дедлоков)  |  ретраи и статусы)|
+-------------------+                            +---------+---------+
          |                                                |
          +----------------------+-------------------------+
                                 |
                                 v
                       +-------------------+
                       |   PostgreSQL 16   |
                       |  (orders, items,  |
                       |  products, events)|
                       +-------------------+
```

### Конечный автомат статусов заказа

Все переходы статусов в `internal/fulfillment` контролируются таблицей допустимых переходов (`CanTransition`) и фиксируются в истории `order_events`:

```text
  [ NEW ] ---> [ RESERVED ] ---> [ DISPATCHED ] ---> [ DELIVERED ]
     |              |                  |
     +--------------+------------------+---> [ CANCELLED ] (финальный)
```

---

## Ключевые инженерные решения

- **Идемпотентная обработка событий:** повторная доставка сообщений из Kafka (например, дубликаты `order.cancelled` или `items.reserved`) безопасно пропускается без повторного снятия резерва со склада.
- **Защита от deadlock при работе с остатками:** перед захватом строчных блокировок `SELECT ... FOR UPDATE` в транзакции PostgreSQL функции `ReservedItems` и `ReleaseItems` детерминированно сортируют позиции по `product_id`.
- **Консьюмер с ретраями и graceful shutdown:** Kafka-консьюмер (`internal/fulfillment/consumer.go`) поддерживает воркеры, ограниченные повторы при ошибках и корректное завершение по `context.Context`.
- **Шифрование чувствительных данных:** конфиденциальные поля заказа шифруются алгоритмом **AES-256-GCM** (`internal/order/crypto.go`) с 32-байтным ключом из переменной `AES_KEY_B64`.
- **Автоматическая проверка в CI:** GitHub Actions на каждый `push` и `pull_request` запускает `go vet ./...`, unit-тесты с детектором гонок (`go test -race -count=1 ./...`), компиляцию пакетов и сборку Docker-образа.

---

## Технологический стек

- **Язык:** Go 1.26
- **База данных:** PostgreSQL 16 (`pgx/v5`, пул соединений и явные транзакции)
- **Брокер сообщений:** Apache Kafka 3.8 в режиме **KRaft** (без ZooKeeper)
- **RPC и контракты:** gRPC и Protocol Buffers (`api/proto/inventory/v1`)
- **Контейнеризация и CI:** Multi-stage `Dockerfile` (запуск от непривилегированного `appuser`), Docker Compose, GitHub Actions

---

## Структура проекта

```text
.
├── .github/workflows/ci.yml        # CI-пайплайн: vet, тесты с -race, сборка и Docker
├── api/proto/inventory/v1/         # Protobuf-схемы и сгенерированный gRPC-код
├── cmd/
│   ├── order-service/              # Точка входа сервиса заказов
│   └── fulfillment-service/        # Точка входа воркера обработки событий
├── deployments/
│   ├── Dockerfile                  # Multi-stage сборка статического бинарника (Alpine)
│   ├── docker-compose.yml          # Локальный стек PostgreSQL 16 и Kafka KRaft
│   └── .env.example                # Шаблон переменных окружения
├── internal/
│   ├── events/                     # Продюсер Kafka и конверты событий
│   ├── fulfillment/                # Консьюмер, обработчики событий, статусы и репозиторий
│   ├── inventory/                  # gRPC-сервер и транзакционный репозиторий склада
│   └── order/                      # Сервис заказов, шифрование AES-GCM и конфигурация
└── migrations/                     # SQL-миграции схемы БД (up / down)
```

---

## Быстрый запуск

### 1. Требования
- Go `1.26+`
- Docker и Docker Compose

### 2. Настройка переменных окружения
```bash
cp deployments/.env.example .env
```

### 3. Запуск инфраструктуры (PostgreSQL и Kafka KRaft)
```bash
docker compose -f deployments/docker-compose.yml up -d
```

### 4. Применение миграций БД
```bash
psql "postgres://order_user:order_password@localhost:5432/order_tracker?sslmode=disable" \
  -f migrations/000001_init_schema.up.sql
```

### 5. Запуск сервисов
```bash
# Запуск сервиса заказов
go run ./cmd/order-service

# Запуск воркера фулфилмента (в отдельном терминале)
go run ./cmd/fulfillment-service
```

---

## Тестирование и сборка Docker-образа

```bash
# Запуск всех unit-тестов с проверкой гонок (-race)
go test -race -count=1 ./...

# Отчёт по покрытию тестами пакетов в internal/
go test -race -coverprofile=coverage.out ./internal/...
go tool cover -func=coverage.out

# Сборка Docker-образа для нужного сервиса
docker build \
  -f deployments/Dockerfile \
  --build-arg SERVICE_NAME=order-service \
  -t order-tracker/order-service:local .
```