# I-LinkMonitor

A modular event monitoring system built on Apache Kafka.

## Modules

| Module | Description |
|---|---|
| `src/modules/kafka` | Kafka broker (Docker, KRaft mode) |
| `src/modules/kafka-producer` | Java app — produces events to Kafka |
| `src/modules/kafka-consumer` | Java app — consumes events from Kafka |

## Prerequisites

- Docker & Docker Compose
- JDK 21
- Maven 3.8+

## Getting Started

### 1. Start Kafka

```bash
cd src/modules/kafka
docker compose up -d
```

Starts a single-node Kafka 3.8.0 broker in KRaft mode (no Zookeeper) on `localhost:9092`.

### 2. Build the modules

```bash
cd src/modules/kafka-producer && mvn package -q
cd src/modules/kafka-consumer && mvn package -q
```

### 3. Run the producer

```bash
cd src/modules/kafka-producer
mvn exec:java -Dexec.mainClass=com.linkmonitor.kafka.producer.Producer
```

On first run the producer creates the `link-events` topic with **4 partitions**, then sends a message every 500 ms:

```
Created topic 'link-events' with 4 partitions
Producing to topic 'link-events' — Ctrl+C to stop

  sent  partition=0  offset=0  key=key-0  value=message-0
  sent  partition=1  offset=0  key=key-1  value=message-1
  ...
```

### 4. Run the consumer

In a separate terminal:

```bash
cd src/modules/kafka-consumer
mvn exec:java -Dexec.mainClass=com.linkmonitor.kafka.consumer.Consumer
```

The consumer joins group `link-monitor-group`, reads from `earliest`, and prints each record with its partition and offset:

```
Consuming from topic 'link-events' (group=link-monitor-group) — Ctrl+C to stop

  recv  partition=0  offset=0  key=key-0  value=message-0
  recv  partition=1  offset=0  key=key-1  value=message-1
  ...
```

### 5. Stop Kafka

```bash
cd src/modules/kafka
docker compose down
```

## Topic layout

| Property | Value |
|---|---|
| Topic name | `link-events` |
| Partitions | 4 |
| Replication factor | 1 |
| Key scheme | `key-{0..3}` (round-robin per partition) |
| Consumer group | `link-monitor-group` |

## Project structure

```
src/modules/
├── kafka/
│   └── docker-compose.yml
├── kafka-producer/
│   ├── pom.xml
│   └── src/main/java/com/linkmonitor/kafka/producer/Producer.java
└── kafka-consumer/
    ├── pom.xml
    └── src/main/java/com/linkmonitor/kafka/consumer/Consumer.java
```
