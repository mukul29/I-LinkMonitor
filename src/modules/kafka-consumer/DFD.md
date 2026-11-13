# Kafka-consumer Data Flow Diagram and Function Index

This document summarizes the current consumer-side flow for the `kafka-consumer` module and the summary-to-master pipeline.

## DFD

```mermaid
flowchart LR
  Producer[Producer emits InvertedIndexDelta] --> Kafka[Kafka topic: debezium.ucc_ind]
  Kafka --> Consumer[ConsumerWorker.run()]
  Consumer --> Assign[Kafka partition assignment]
  Assign --> Store1[Per-partition StateStore (RocksDB)]
  Assign --> ViolMap[Per-partition violation map]
  Consumer --> Dispatch[HandlerFactory.getHandler()]
  Dispatch --> UCC[UccIndHandler.handle()]
  UCC --> Count[Update count for (file, column, value)]
  Count --> Viol[Update violation count for (file, column)]
  Viol --> RocksDB[Persist in RocksDB]
  RocksDB --> Offset[Commit Kafka offset]

  Viol --> Summary[buildPartitionSummary()]
  Summary --> SummaryProto[AggregatedUccPartitionData protobuf]
  SummaryProto --> Grpc[Partition gRPC client -> Master service]
  Grpc --> Master[MasterNode in kafka-master]
  Master --> Aggregator[Aggregate per-partition snapshots]
  Aggregator --> UI[WebSocket / UI dashboard]

  Kafka --> FDS[FdsHandler]
```

  ### Current FD implementation

  The FD topic is implemented: the producer emits row-oriented `FdRecord` protobuf messages,
  keyed by file, LHS column, and LHS value. `FdsHandler` maintains RHS occurrence counts and
  per-pair violation totals in RocksDB. Each consumer partition includes its FD violation
  snapshot in the same gRPC summary message used for UCC/IND state; the master replaces that
  partition's latest snapshot and immediately prints FD candidates and violations aggregated
  from the snapshots currently reported. Results refresh as additional partition snapshots
  arrive, so early output can change. FD snapshots are sent on partition assignment and after
  each consumed batch.

## Target architecture

The current consumer-side summary was useful as a first pass, but the intended production architecture is:

- `kafka-consumer` remains the ingestion/processing side for Kafka events.
- `kafka-master` becomes the independent orchestration service.
- each consumer partition pushes its `AggregatedUccPartitionData` snapshot to the master through gRPC, not through a Kafka summary topic.
- the master node aggregates those partition snapshots, decides which UCC candidates matter, and exposes live updates to a UI over WebSockets.

## Partition summary message format

Each partition emits one protobuf message to the master service. The payload is intentionally compact and summarises the local violation snapshot for that partition:

```proto
message ColumnViolation {
  string column = 1;
  int32 number = 2;
}

message FileViolationSummary {
  string file_name = 1;
  repeated ColumnViolation violations = 2;
}

message AggregatedUccPartitionData {
  int32 partition_id = 1;
  repeated FileViolationSummary snapshot = 2;
  int64 snapshot_time_ms = 3;
}
```

This means each message contains:
- the Kafka partition id that produced it,
- a snapshot of files that currently violate the UCC rule,
- each file's list of affected columns and violation counts,
- the timestamp when the snapshot was built.

## Function/class index

- `Consumer.main` — [src/modules/kafka-consumer/src/main/java/com/linkmonitor/kafka/consumer/Consumer.java](src/modules/kafka-consumer/src/main/java/com/linkmonitor/kafka/consumer/Consumer.java#L14)
  - Input fmt: `String[] args`
  - What happens: reads env config (`BOOTSTRAP_SERVERS`, `GROUP_ID`, `STATE_DIR`, `NUM_THREADS`), creates one `ConsumerWorker` per thread, starts them, and waits for shutdown.
  - Output fmt: running consumer workers.

- `ConsumerWorker` constructor — [src/modules/kafka-consumer/src/main/java/com/linkmonitor/kafka/consumer/ConsumerWorker.java](src/modules/kafka-consumer/src/main/java/com/linkmonitor/kafka/consumer/ConsumerWorker.java#L44)
  - Input fmt: `workerId, bootstrapServers, groupId, stateDir, topics`
  - What happens: creates a Kafka consumer with byte-array value deserializer and configures group/offset settings.
  - Output fmt: a configured `KafkaConsumer` instance.

- `ConsumerWorker.requestStop` — [src/modules/kafka-consumer/src/main/java/com/linkmonitor/kafka/consumer/ConsumerWorker.java](src/modules/kafka-consumer/src/main/java/com/linkmonitor/kafka/consumer/ConsumerWorker.java#L60)
  - Input fmt: none
  - What happens: calls `consumer.wakeup()` to stop the poll loop cleanly.
  - Output fmt: stop signal.

- `ConsumerWorker.run` — [src/modules/kafka-consumer/src/main/java/com/linkmonitor/kafka/consumer/ConsumerWorker.java](src/modules/kafka-consumer/src/main/java/com/linkmonitor/kafka/consumer/ConsumerWorker.java#L69)
  - Input fmt: none
  - What happens: subscribes to topics, opens per-partition `StateStore`s on rebalance, polls Kafka records, dispatches to topic handlers, batches state mutations in `WriteContext`, flushes them, and commits offsets.
  - Output fmt: state updates in RocksDB and committed Kafka offsets.

- `ConsumerMetricsReporter.maybeLog` — [src/modules/kafka-consumer/src/main/java/com/linkmonitor/kafka/consumer/ConsumerMetricsReporter.java](src/modules/kafka-consumer/src/main/java/com/linkmonitor/kafka/consumer/ConsumerMetricsReporter.java#L39)
  - Input fmt: none
  - What happens: periodically logs consumer throughput metrics from Kafka’s built-in metric registry.
  - Output fmt: console metrics line.

- `HandlerFactory.getHandler` — [src/modules/kafka-consumer/src/main/java/com/linkmonitor/kafka/consumer/handler/HandlerFactory.java](src/modules/kafka-consumer/src/main/java/com/linkmonitor/kafka/consumer/handler/HandlerFactory.java#L14)
  - Input fmt: `String topic`
  - What happens: returns the matching topic handler for `debezium.ucc_ind` or `debezium.fds`.
  - Output fmt: `TopicHandler<?>` instance.

- `TopicHandler.dispatch` — [src/modules/kafka-consumer/src/main/java/com/linkmonitor/kafka/consumer/handler/TopicHandler.java](src/modules/kafka-consumer/src/main/java/com/linkmonitor/kafka/consumer/handler/TopicHandler.java#L24)
  - Input fmt: raw `ConsumerRecord<String, byte[]>`
  - What happens: parses bytes via `parse()`, wraps them in a typed `ConsumerRecord`, then calls `handle()`.
  - Output fmt: typed record passed to concrete handler.

- `UccIndHandler.parse` — [src/modules/kafka-consumer/src/main/java/com/linkmonitor/kafka/consumer/handler/UccIndHandler.java](src/modules/kafka-consumer/src/main/java/com/linkmonitor/kafka/consumer/handler/UccIndHandler.java#L48)
  - Input fmt: `byte[]`
  - What happens: parses protobuf bytes into `InvertedIndexDelta`.
  - Output fmt: `InvertedIndexDelta` protobuf object.

- `UccIndHandler.handle` — [src/modules/kafka-consumer/src/main/java/com/linkmonitor/kafka/consumer/handler/UccIndHandler.java](src/modules/kafka-consumer/src/main/java/com/linkmonitor/kafka/consumer/handler/UccIndHandler.java#L53)
  - Input fmt: `ConsumerRecord<String, InvertedIndexDelta>` plus `WriteContext`
  - What happens: for each `(columnId -> delta)` in the message, it updates the per-column count for the value, tracks UCC violations, and stages writes in RocksDB via `WriteContext`.
  - Output fmt: mutated state in RocksDB and in-memory violation map.

- `UccIndHandler.loadViolations` — [src/modules/kafka-consumer/src/main/java/com/linkmonitor/kafka/consumer/handler/UccIndHandler.java](src/modules/kafka-consumer/src/main/java/com/linkmonitor/kafka/consumer/handler/UccIndHandler.java#L15)
  - Input fmt: `StateStore`
  - What happens: scans the RocksDB violation prefix and loads violation counters into a map.
  - Output fmt: `Map<Long, Integer>`.

- `UccIndHandler.logUccCandidates` — [src/modules/kafka-consumer/src/main/java/com/linkmonitor/kafka/consumer/handler/UccIndHandler.java](src/modules/kafka-consumer/src/main/java/com/linkmonitor/kafka/consumer/handler/UccIndHandler.java#L31)
  - Input fmt: `TopicPartition, StateStore`
  - What happens: scans the UCC state and prints candidate columns/values that are currently considered UCC-like.
  - Output fmt: console summary.

- `FdsHandler.parse` — [src/modules/kafka-consumer/src/main/java/com/linkmonitor/kafka/consumer/handler/FdsHandler.java](src/modules/kafka-consumer/src/main/java/com/linkmonitor/kafka/consumer/handler/FdsHandler.java#L14)
  - Input fmt: `byte[]`
  - What happens: leaves bytes as-is because FD payload schema is not defined yet.
  - Output fmt: `byte[]`.

- `FdsHandler.handle` — [src/modules/kafka-consumer/src/main/java/com/linkmonitor/kafka/consumer/handler/FdsHandler.java](src/modules/kafka-consumer/src/main/java/com/linkmonitor/kafka/consumer/handler/FdsHandler.java#L19)
  - Input fmt: `ConsumerRecord<String, byte[]>`
  - What happens: logs topic/partition/offset/key/payload size.
  - Output fmt: console log only.

- `WriteContext.get` — [src/modules/kafka-consumer/src/main/java/com/linkmonitor/kafka/consumer/store/WriteContext.java](src/modules/kafka-consumer/src/main/java/com/linkmonitor/kafka/consumer/store/WriteContext.java#L29)
  - Input fmt: `byte[] key`
  - What happens: first checks the local read cache, then falls back to RocksDB.
  - Output fmt: value bytes (or `null`).

- `WriteContext.put` — [src/modules/kafka-consumer/src/main/java/com/linkmonitor/kafka/consumer/store/WriteContext.java](src/modules/kafka-consumer/src/main/java/com/linkmonitor/kafka/consumer/store/WriteContext.java#L36)
  - Input fmt: `byte[] key, byte[] value`
  - What happens: stages the mutation in a WriteBatch and updates the read cache.
  - Output fmt: pending state change.

- `WriteContext.flush` — [src/modules/kafka-consumer/src/main/java/com/linkmonitor/kafka/consumer/store/WriteContext.java](src/modules/kafka-consumer/src/main/java/com/linkmonitor/kafka/consumer/store/WriteContext.java#L56)
  - Input fmt: none
  - What happens: atomically writes the batch plus the latest offset to RocksDB.
  - Output fmt: durable persisted state.

- `StateStore` — [src/modules/kafka-consumer/src/main/java/com/linkmonitor/kafka/consumer/store/StateStore.java](src/modules/kafka-consumer/src/main/java/com/linkmonitor/kafka/consumer/store/StateStore.java#L31)
  - Input fmt: `String path`
  - What happens: opens one RocksDB instance per partition and exposes `get`, `scan`, `write`, and offset read/write helpers.
  - Output fmt: persistent state store.

- `ReadCache` — [src/modules/kafka-consumer/src/main/java/com/linkmonitor/kafka/consumer/store/ReadCache.java](src/modules/kafka-consumer/src/main/java/com/linkmonitor/kafka/consumer/store/ReadCache.java#L15)
  - Input fmt: `byte[] key` / `byte[] value`
  - What happens: keeps a bounded in-memory cache of recent RocksDB reads to avoid repeated I/O.
  - Output fmt: cached value bytes.

- `UccStateKeys.countKey` — [src/modules/kafka-consumer/src/main/java/com/linkmonitor/kafka/consumer/handler/UccStateKeys.java](src/modules/kafka-consumer/src/main/java/com/linkmonitor/kafka/consumer/handler/UccStateKeys.java#L22)
  - Input fmt: `fileId, columnId, value`
  - What happens: encodes the count-key binary layout for RocksDB.
  - Output fmt: `byte[]` key.

- `UccStateKeys.violationKey` — [src/modules/kafka-consumer/src/main/java/com/linkmonitor/kafka/consumer/handler/UccStateKeys.java](src/modules/kafka-consumer/src/main/java/com/linkmonitor/kafka/consumer/handler/UccStateKeys.java#L28)
  - Input fmt: `fileId, columnId`
  - What happens: encodes the violation-key binary layout for RocksDB.
  - Output fmt: `byte[]` key.

## Notes

- The consumer is stateful and durable: it persists counts and offsets into RocksDB per partition.
- The UCC logic uses counts and violation counters to detect “same value appears in more than one row” patterns.
- The FDS topic is currently a stub and only logs payload size.
- The master is now planned as a separate service in `kafka-master`, with gRPC as the partition-to-master transport and WebSockets for live UI updates.
- Kafka summary topics are a temporary compatibility layer; the long-term contract should be gRPC-based between the partition workers and the master aggregator.
