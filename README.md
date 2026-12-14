---

# PHP Kafka Mini-Project

A lightweight PHP 8.2+ project built directly on top of `ext-rdkafka` (without a heavy framework) to explore Apache Kafka producers, consumers, partition ordering by key, manual offset commits, idempotency, exponential backoff retries, and Dead Letter Queue (DLQ) forwarding.

## What It Consists Of

* **Domain Event (`OrderCreatedEvent`):** Represents an `order.created` event with a unique `eventId`, partition key `orderId`, `customerId`, `amountInCents`, and ISO-8601 `occurredAt` timestamp.
* **Idempotent Producer (`OrderEventProducer`):** Configures `enable.idempotence=true` and `acks=all`, uses `orderId` as the partition key to preserve event ordering per order, flushes buffered messages, and supports publishing envelopes to a DLQ topic.
* **Resilient Consumer (`OrderEventConsumer`):** Subscribes to the main orders topic in a consumer group with `enable.auto.commit=false`, skips already-processed `eventId`s via `ProcessedEventStore`, retries transient failures with exponential backoff, and forwards exhausted failures to a DLQ topic before committing the offset.
* **Idempotency Store (`ProcessedEventStore`):** Tracks processed `eventId`s using lock-protected files so duplicate deliveries do not re-trigger side effects.
* **Environment Loader (`bin/env.php`):** Loads key-value pairs from `.env` (stripping surrounding quotes) into `getenv()`, `$_ENV`, and `$_SERVER`.

## Project Structure

```text
php-kafka/
├── bin/
│   ├── consume.php
│   ├── env.php
│   ├── produce.php
│   └── test_orders.php
├── src/
│   ├── Consumer/
│   │   └── OrderEventConsumer.php
│   ├── Event/
│   │   └── OrderCreatedEvent.php
│   ├── Idempotency/
│   │   └── ProcessedEventStore.php
│   └── Producer/
│       └── OrderEventProducer.php
├── .env.example
├── composer.json
└── README.md

```

## Local Installation

### Prerequisites

* **PHP 8.2+** with the **`rdkafka`** extension enabled (`php -m | grep rdkafka`).
* **Composer** installed.
* An **Apache Kafka broker** (KRaft mode) reachable at `localhost:9092` (for example, via Docker).

### Setup Steps

1. Install PHP dependencies:
```bash
composer install

```


2. Create your local `.env` file from `.env.example` and adjust values if needed:
```bash
cp .env.example .env

```


Example `.env`:
```dotenv
KAFKA_BROKERS="localhost:9092"
KAFKA_TOPIC="orders.events"
KAFKA_GROUP_ID="order-notifications-consumer"
KAFKA_DLQ_TOPIC="orders.events.dlq"

```


3. Verify `.env` loading with `getenv()`:
```bash
php -r "require 'bin/env.php'; loadEnv('.env'); var_dump(getenv('KAFKA_TOPIC'));"

```


4. Ensure a Kafka broker is running on `localhost:9092` (e.g., a local Docker container named `local-kafka` exposing port `9092`).

## Running the Project

### 1. Start the Consumer

In a terminal, start the long-running consumer worker:

```bash
php bin/consume.php

```

It loads `.env`, subscribes to `KAFKA_TOPIC`, and waits for incoming order events until stopped (`Ctrl+C` / `SIGINT` / `SIGTERM`).

### 2. Publish a Single Order Event

In another terminal, run `bin/produce.php` (`[orderId] [customerId] [amountInCents]`):

```bash
php bin/produce.php ord_1001 cust_42 4999

```

## Simulating and Running the Tests

### 1. Ordering and Idempotency (Duplicate Event Test)

Run `bin/test_orders.php` while `bin/consume.php` is running:

```bash
php bin/test_orders.php

```

What happens:

* Publishes events for `ord_2001`, `ord_2002`, and a follow-up event for `ord_2001` (sharing `orderId` `ord_2001` keeps those events ordered on the same partition).
* Intentionally re-sends the first event with the **same `eventId**`.
* The consumer processes the unique events and logs that the duplicate `eventId` is ignored by `ProcessedEventStore`.

### 2. Failure Simulation, Exponential Backoff Retry, and DLQ

Trigger a simulated processing failure (for example, using `fail_me` or an amount `>= 90000` if configured in `processOrder()`):

```bash
php bin/produce.php ord_20000 fail_me 95000

```

What happens:

* `processOrder()` throws an exception during processing.
* `OrderEventConsumer` retries with exponential backoff (`baseDelayMs * 2^(attempt - 1)`, e.g., `200ms`, `400ms`, `800ms`) up to `maxRetries`.
* Once retries are exhausted, the consumer publishes an envelope containing the error metadata and original payload to the DLQ topic (`orders.events.dlq`) and commits the offset on the main topic so the partition is not blocked.

Optionally, inspect a message from the DLQ topic (if using a `local-kafka` container):

```bash
docker exec local-kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic orders.events.dlq \
  --from-beginning \
  --max-messages 1

```