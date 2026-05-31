# I-LinkMonitor

A modular event monitoring system built on Apache Kafka. The producer replays TPC-H CSV data as Debezium-style CDC events (inserts and deletes); the consumer reads those events and prints them to the console.

## Modules

| Module | Description |
|---|---|
| `src/modules/kafka` | Kafka broker (Docker, KRaft mode) |
| `src/modules/kafka-producer` | Java app — reads TPC-H CSVs and publishes CDC events to Kafka |
| `src/modules/kafka-consumer` | Java app — consumes CDC events and prints them to stdout |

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

for producer
```bash
cd src/modules/kafka-producer && mvn package
```
for consumer
```bash
cd src/modules/kafka-consumer && mvn package
```

### 3. Place TPC-H data

The producer expects delimited CSV files under `data/TPCH/` (relative to the repo root):
To use a different directory, pass `-DdataDir=<path>` when running the producer.

### 4. Run the producer

```bash
cd src/modules/kafka-producer
mvn exec:java -Dexec.mainClass=com.linkmonitor.kafka.producer.Producer
```

On first run the producer creates the three topics, then replays every CSV into each topic:

```
Created topic 'debezium.inds'
Created topic 'debezium.uccs'
Created topic 'debezium.fds'

=== Replaying TPC-H tables → 'debezium.inds' ===
  [  customer] batch    1: 1000 inserts | 0 lagged deletes | 10 same-batch deletes
  [  lineitem] batch    1: 1000 inserts | 87 lagged deletes | 13 same-batch deletes
  ...

All topics replayed.
```

### 5. Run the consumer

In a separate terminal:

```bash
cd src/modules/kafka-consumer
mvn exec:java -Dexec.mainClass=com.linkmonitor.kafka.consumer.Consumer
```

The consumer joins group `link-monitor-group`, reads from `earliest`, and prints each record:

```
Consuming from [debezium.inds, debezium.uccs, debezium.fds] (group=link-monitor-group) — Ctrl+C to stop

[debezium.inds p=0 off=0] key=1
{"op":"c","before":null,"after":{"c_custkey":"1","c_name":"Customer#000000001",...},"source":{"table":"customer"}}

[debezium.inds p=0 off=1] key=2
{"op":"d","before":{"c_custkey":"2","c_name":"Customer#000000002",...},"after":null,"source":{"table":"customer"}}

...
```

### 6. Stop Kafka

```bash
cd src/modules/kafka
docker compose down
```

## Event format

Each Kafka message value is a JSON object modelled after the Debezium envelope:

| Field | Type | Description |
|---|---|---|
| `op` | `"c"` or `"d"` | Operation — `c` = insert, `d` = delete |
| `before` | object \| null | Row state before the operation |
| `after` | object \| null | Row state after the operation |
| `source.table` | string | Source TPC-H table name |

The message key is the first column value of the row (primary key).

## Topic layout

| Property | Value |
|---|---|
| Topics | `debezium.inds`, `debezium.uccs`, `debezium.fds` |
| Partitions | 4 per topic |
| Replication factor | 1 |
| Consumer group | `link-monitor-group` |
| Delete rate | ~10% of each batch (split between lagged and same-batch deletes) |

## Project structure

```
data/
└── TPCH/                    # TPC-H CSV input files (not committed)
src/modules/
├── kafka/
│   └── docker-compose.yml
├── kafka-producer/
│   ├── pom.xml
│   └── src/main/java/com/linkmonitor/kafka/producer/
│       └── Producer.java
└── kafka-consumer/
    ├── pom.xml
    └── src/main/java/com/linkmonitor/kafka/consumer/
        └── Consumer.java
```
