# I-LinkMonitor

A Kafka-based pipeline for streaming **UCC (Unique Column Combination) discovery** over tabular datasets.

A column is a UCC candidate as long as no value appears in more than one row. The producer turns CSV rows into a stream of inverted-index *deltas* (one signed `+1`/`−1` per occurrence) and publishes them to Kafka; the consumer accumulates those deltas into a per-(file, column) value-frequency table in RocksDB, and continuously reports which columns still qualify as UCC candidates.

## Architecture

```
    CSVs                 Kafka                       Consumer              Master Node
  ┌───────┐    ┌────────────────────────┐    ┌──────────────────┐    ┌──────────────────┐
  │ *.csv │──▶ │ debezium.ucc_ind       │──▶ │ RocksDB          │──▶ │ gRPC Service     │
  └───────┘    │ (InvertedIndexDelta)   │    │ value-frequency  │    │ (Aggregator)     │
   Producer    └────────────────────────┘    │ + UCC oracle     │    └──────────────────┘
                                              └──────────────────┘
```

Each Kafka message is keyed by the *value* string and carries a `file_id`, a `column_id → signed_count` map (so inserts and deletes net out across a batch), and is encoded as protobuf. To exercise the delete path end-to-end, the producer synthesizes a small fraction of CDC-style deletes (some lagged across batches, some within the same batch).

## Components

### Master Node
The Master Node (`kafka-master`) runs a gRPC service that aggregates partition summaries from all consumer instances. Each consumer periodically reports its partition state (file and column UCC candidates with violation counts) to the master node, which consolidates these reports to provide a global view of the system. The master node is essential for coordinating across multiple consumer partitions and generating final UCC determination across the entire dataset.

## Prerequisites

- Docker & Docker Compose
- JDK 21 + Maven 3.8+

## Running it

Start Kafka, start the master node, start the consumer(s), then run the producer once per dataset.

```bash
# 1. Kafka broker
cd src/modules/kafka
docker compose up -d

# 2. Master Node (gRPC server aggregating partition summaries)
cd ../kafka-master
mvn clean install
mvn exec:java -Dexec.mainClass=com.linkmonitor.master.MasterNode

# 3. Consumer (joins group link-monitor-group, persists state to a Docker volume)
cd ../kafka-consumer
docker compose build && docker compose up
docker logs -f link-monitor-consumer    # use -d above; if you want to watch

# 4. Producer — place CSVs under ./data (or pass -DdataDir=<path>)
cd ../kafka-producer
mvn clean install
mvn exec:java -Dexec.mainClass=com.linkmonitor.kafka.producer.Producer
```

Tear everything down with `docker compose down` in each of `kafka/`, `kafka-master/`, and `kafka-consumer/`.

## Rerun from scratch

To swap in a new dataset (or replay the algorithm from offset zero), wipe the consumer's RocksDB volume and recreate the Kafka topic. The producer recreates the topic on its next run.

```bash
# Stop and remove containers
cd ../kafka-master
# No container to stop (runs via Maven)

cd ../kafka-consumer
docker compose down -v

# Drop the Kafka topic so it gets recreated empty
docker exec kafka /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server localhost:9092 \
    --delete --topic debezium.ucc_ind

# Restart consumer (master node is started separately via Maven)
cd ../kafka-master
mvn exec:java -Dexec.mainClass=com.linkmonitor.master.MasterNode &

cd ../kafka-consumer
docker compose up -d

# Re-run the producer with the new dataset
cd ../kafka-producer
mvn exec:java -Dexec.mainClass=com.linkmonitor.kafka.producer.Producer
```
Resetting the Kafka consumer-group offset is **not** required: deleting and recreating the topic invalidates the group's stored offset, and `auto.offset.reset=earliest` makes the consumer read from offset 0 of the fresh topic.
