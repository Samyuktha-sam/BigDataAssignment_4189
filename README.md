Kafka Orders (Spring Boot + Avro)
=================================

This project demonstrates a Kafka-based system that produces and consumes order messages using Avro serialization. It includes:

- Real-time aggregation: running average of order prices
- Retry logic with exponential backoff for transient failures
- Dead Letter Queue (DLQ) for messages that fail after retries
- Live demo via a scheduled producer and logging consumers

Architecture
------------
- Topic `orders`: Avro `Order` records {orderId, product, price}.
- Consumer computes a running average and publishes Avro `OrderAverage` to topic `orders-avg`.
- Retries are handled by Spring Kafka `DefaultErrorHandler` with exponential backoff.
- After retries are exhausted, records are sent to `orders.DLQ`. A DLQ consumer logs them.

Prerequisites
-------------
- Docker Desktop installed and running.
- Java 21 and Gradle wrapper (included).

Run Kafka + Schema Registry
---------------------------
1. In a terminal from the repo root:

```bash
docker compose up -d
```

Services started:
- Kafka: `localhost:9092`
- Schema Registry: `http://localhost:8081`

Build and Run the App
---------------------

```bash
cd demo
./gradlew clean build
./gradlew bootRun
```

On Windows PowerShell:

```powershell
cd demo
.\gradlew.bat clean build
.\gradlew.bat bootRun
```

What You'll See
---------------
- Every 2 seconds the producer sends a random `Order` to `orders`.
- The consumer logs each order and the updated running average, and publishes `OrderAverage` to `orders-avg`.
- About 10% of messages simulate transient errors to exercise retry logic.
- Records failing after retries go to `orders.DLQ` and are logged by the DLQ consumer.

Configuration
-------------
Main settings are in `demo/src/main/resources/application.properties`:
- `kafka.bootstrap-servers=localhost:9092`
- `schema.registry.url=http://localhost:8081`
- Topic names: `app.topic.orders`, `app.topic.orders-dlq`, `app.topic.orders-avg`
- Producer rate: `app.producer.rate.ms`

Avro Schemas
------------
- `demo/src/main/avro/order.avsc`
- `demo/src/main/avro/order_average.avsc`

Gradle will generate Java classes for these schemas automatically.

Stop Stack
----------

```bash
docker compose down -v
```

Notes
-----
- Topics are auto-created by the app on startup.
- Uses Confluent Schema Registry and `kafka-avro-serializer`.


