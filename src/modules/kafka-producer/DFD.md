# Kafka-producer Data Flow Diagram and Function Index

This document summarizes the data flow for the `kafka-producer` module and lists key functions with their file/line references, input format, behavior, and output format. Use this as a quick reference when revisiting or comparing versions.

**DFD**

```mermaid
flowchart LR
  CSV[CSV files (DATA_DIR)] --> TS_ctor[`TableStream.<init>()`]
  TS_ctor --> TS_next[`TableStream.nextBatch()`]
  TS_next --> Flush[`Producer.flushBatch()`]
  Flush --> Contrib[`Producer.contribute()`]
  Flush --> Pool[`Producer.DeletePool.*`]
  Contrib --> BuildMsg[Build InvertedIndexDelta proto]
  BuildMsg --> Serialize[`InvertedIndexDeltaSerializer -> ProtobufSerializer.serialize()`]
  Serialize --> Kafka[KafkaProducer.send -> topic: debezium.ucc_ind]
  NoteRight[K: TOPIC_FD defined but FD publishing TODO] --> Kafka
```

**Functions (compact)**

- `Producer.main` — [src/modules/kafka-producer/src/main/java/com/linkmonitor/kafka/producer/Producer.java](src/modules/kafka-producer/src/main/java/com/linkmonitor/kafka/producer/Producer.java#L198)
  - Input fmt: `String[] args` (optional `-DdataDir`)
  - What happens: ensure topics, discover CSV files, build `TableStream`s, configure `KafkaProducer` with `InvertedIndexDeltaSerializer`, round-robin `nextBatch()` + `flushBatch()` until exhausted, close resources
  - Output fmt: stream of `InvertedIndexDelta` messages published to `debezium.ucc_ind`

- `Producer.ensureTopics` — [src/modules/kafka-producer/src/main/java/com/linkmonitor/kafka/producer/Producer.java](src/modules/kafka-producer/src/main/java/com/linkmonitor/kafka/producer/Producer.java#L172)
  - Input fmt: none (uses `BOOTSTRAP_SERVERS`, `TOPICS`)
  - What happens: uses `AdminClient` to create missing topics declared in `TOPICS`
  - Output fmt: topics created/ensured (no return)

- `TableStream.TableStream` — [src/modules/kafka-producer/src/main/java/com/linkmonitor/kafka/producer/TableStream.java](src/modules/kafka-producer/src/main/java/com/linkmonitor/kafka/producer/TableStream.java#L40)
  - Input fmt: `Path csvPath, int fileId, int batchSize, long seed`
  - What happens: opens CSV parser, builds `columnIds` map (header→column id), prepares iterator and per-table `DeletePool`
  - Output fmt: `TableStream` instance (holds parser, iterator, `columnIds`, `DeletePool`)

- `TableStream.nextBatch` — [src/modules/kafka-producer/src/main/java/com/linkmonitor/kafka/producer/TableStream.java](src/modules/kafka-producer/src/main/java/com/linkmonitor/kafka/producer/TableStream.java#L51)
  - Input fmt: internal iterator, `batchSize`
  - What happens: reads up to `batchSize` CSV rows, increments `lineNo`, returns `CsvRow(lineNo, Map<header,value>)`
  - Output fmt: `List<Producer.CsvRow>`

- `Producer.flushBatch` — [src/modules/kafka-producer/src/main/java/com/linkmonitor/kafka/producer/Producer.java](src/modules/kafka-producer/src/main/java/com/linkmonitor/kafka/producer/Producer.java#L105)
  - Input fmt: `KafkaProducer<String, LinkEventProto.InvertedIndexDelta> producer, TableStream s, List<CsvRow> batch`
  - What happens: compute delete sampling (`lagged`/`same-batch`), update `pool`, build `deltas` map (value -> column_id -> signed count) by calling `contribute`, build `InvertedIndexDelta` protos for non-zero deltas and `producer.send` them to `debezium.ucc_ind`, flush and log
  - Output fmt: Kafka messages (key=`value` string, value=`InvertedIndexDelta` proto)

- `Producer.DeletePool` (class) — [src/modules/kafka-producer/src/main/java/com/linkmonitor/kafka/producer/Producer.java](src/modules/kafka-producer/src/main/java/com/linkmonitor/kafka/producer/Producer.java#L49)
  - Purpose: sliding-window pool to sample deletes and track already-deleted row ids

- `Producer.DeletePool.add` — [src/modules/kafka-producer/src/main/java/com/linkmonitor/kafka/producer/Producer.java](src/modules/kafka-producer/src/main/java/com/linkmonitor/kafka/producer/Producer.java#L57)
  - Input fmt: `List<CsvRow> batch`
  - What happens: append batch into buckets, evict oldest buckets if pool exceeds capacity, update deleted set
  - Output fmt: mutated pool state

- `Producer.DeletePool.sampleLagged` — [src/modules/kafka-producer/src/main/java/com/linkmonitor/kafka/producer/Producer.java](src/modules/kafka-producer/src/main/java/com/linkmonitor/kafka/producer/Producer.java#L67)
  - Input fmt: `int n`
  - What happens: sample up to `n` eligible older rows (respecting `DELETE_LAG`)
  - Output fmt: `List<CsvRow>`

- `Producer.DeletePool.sampleCurrent` — [src/modules/kafka-producer/src/main/java/com/linkmonitor/kafka/producer/Producer.java](src/modules/kafka-producer/src/main/java/com/linkmonitor/kafka/producer/Producer.java#L79)
  - Input fmt: `int n, List<CsvRow> batch`
  - What happens: sample up to `n` non-deleted rows from the current batch
  - Output fmt: `List<CsvRow>`

- `Producer.DeletePool.sample` (private helper) — [src/modules/kafka-producer/src/main/java/com/linkmonitor/kafka/producer/Producer.java](src/modules/kafka-producer/src/main/java/com/linkmonitor/kafka/producer/Producer.java#L87)
  - Input fmt: `List<CsvRow> population, int k`
  - What happens: Fisher–Yates partial shuffle to return sample without replacement
  - Output fmt: `List<CsvRow>`

- `Producer.contribute` — [src/modules/kafka-producer/src/main/java/com/linkmonitor/kafka/producer/Producer.java](src/modules/kafka-producer/src/main/java/com/linkmonitor/kafka/producer/Producer.java#L156)
  - Input fmt: `Map<String, Map<Integer,Integer>> deltas, CsvRow row, Map<String,Integer> columnIds, int sign`
  - What happens: for each (columnName→cellValue) in row, look up `columnId` and merge `sign` into `deltas[cellValue][columnId]`
  - Output fmt: mutated `deltas` map

- `InvertedIndexDeltaSerializer` — [src/modules/kafka-producer/src/main/java/com/linkmonitor/kafka/producer/serialization/InvertedIndexDeltaSerializer.java](src/modules/kafka-producer/src/main/java/com/linkmonitor/kafka/producer/serialization/InvertedIndexDeltaSerializer.java#L5)
  - Input fmt: `LinkEventProto.InvertedIndexDelta` proto
  - What happens: extends `ProtobufSerializer` (no extra logic)
  - Output fmt: `byte[]` (proto bytes via `toByteArray()`)

- `ProtobufSerializer.serialize` — [src/modules/kafka-producer/src/main/java/com/linkmonitor/kafka/producer/serialization/ProtobufSerializer.java](src/modules/kafka-producer/src/main/java/com/linkmonitor/kafka/producer/serialization/ProtobufSerializer.java#L9)
  - Input fmt: `String topic, T message extends MessageLite`
  - What happens: returns `message == null ? null : message.toByteArray()`
  - Output fmt: `byte[]`

- `LinkEventSerializer` — [src/modules/kafka-producer/src/main/java/com/linkmonitor/kafka/producer/serialization/LinkEventSerializer.java](src/modules/kafka-producer/src/main/java/com/linkmonitor/kafka/producer/serialization/LinkEventSerializer.java#L5)
  - Input/output: same pattern as `InvertedIndexDeltaSerializer` but for `LinkEvent` proto (not used by `Producer.java` currently)

**Protos**

- `LinkEvent` — [src/modules/kafka-producer/src/main/protobuf/link_event.proto](src/modules/kafka-producer/src/main/protobuf/link_event.proto#L7)
- `InvertedIndexDelta` — [src/modules/kafka-producer/src/main/protobuf/link_event.proto](src/modules/kafka-producer/src/main/protobuf/link_event.proto#L22)

**Notes**

- The producer keys Kafka messages by `value` string (`ProducerRecord<>(TOPIC_UCC_IND, e.getKey(), msg)`), ensuring identical values are partition-coherent.
- `TOPIC_FD` is defined but FD publishing is a TODO in `Producer.java`.

---

Generated by developer tooling; update this file when you change the upstream flow to enable diffs between versions.
