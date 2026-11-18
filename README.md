# I-LinkMonitor

A Kafka-based pipeline for streaming **UCC (Unique Column Combination) discovery** over tabular datasets.

A column is a UCC candidate as long as no value appears in more than one row. A raw dataset is first compiled into a **CDC workload** — the same rows, each tagged as an insert or a delete — and the producer then replays that workload into Kafka as a stream of inverted-index *deltas* (one signed `+1`/`−1` per occurrence); the consumer accumulates those deltas into a per-(file, column) value-frequency table in RocksDB, and continuously reports which columns still qualify as UCC candidates.

## Architecture

```
   CSVs        Workload CSVs            Kafka                     Consumer            Master Node
 ┌───────┐      ┌───────────┐   ┌────────────────────┐    ┌──────────────────┐   ┌──────────────┐
 │ *.csv │ ──▶  │ op;a;b;c  │──▶│ debezium.ucc_ind   │──▶ │ RocksDB          │──▶│ gRPC Service │
 │ debezium.fds       │──▶ │ FD state         │    │ UCC/IND/FD   │
 └───────┘      │ i / d     │   │ (InvertedIndexDelta)│   │ value-frequency  │   │ (Aggregator) │
              ▲ └───────────┘ ▲ └────────────────────┘    │ + UCC oracle     │   └──────────────┘
    workload-generator     Producer                       └──────────────────┘
```

Each Kafka message is keyed by the *value* string and carries a `file_id` and a `column_id → signed_count` map (so inserts and deletes net out across a batch), encoded as protobuf.

### Why a separate workload step

The insert/delete stream lives in the data, not in the producer. That buys three things:

- **Reproducibility** — a workload is a file. The same file replays identically across runs and producer versions, so benchmark numbers are comparable.
- **Hand-written test cases** — you can write a six-line CSV that inserts a duplicate to kill a UCC candidate, then deletes it to restore candidacy, instead of hoping random sampling produces that shape.
- **A free batch size** — signed deltas are additive, so the consumer reaches the same state under any batch size. Delete distances in a workload are measured in *rows*, never batches, which leaves `batchSize` a pure performance knob the producer can sweep. Larger batches cancel more insert/delete pairs before they ever reach Kafka; the producer reports how many.

## Components

### Workload Generator
`workload-generator` compiles a directory of plain CSVs into a replayable CDC workload, one output CSV per input file. Each row gains a leading `op` column holding `i` (insert) or `d` (delete), and every inserted row has a `deleteRate` chance of reappearing as a delete carrying the full row, a uniformly random number of rows later (capped by `maxGap`, and by the rows remaining so nothing clumps at end of file). A delete is always emitted after the insert it undoes, and the run is deterministic for a given `seed`.

Because deletes repeat the whole row, the producer needs no state beyond the batch in hand — it reads `op`, picks a sign, and aggregates.

| Property | Default | Meaning |
| --- | --- | --- |
| `-DinputDir` | `../../../data/TPCH` | Directory of source CSVs (walked recursively) |
| `-DoutputDir` | `<inputDir>-workload` | Where the workload is written |
| `-DdeleteRate` | `0.1` | Fraction of inserted rows that are later deleted |
| `-DmaxGap` | `500000` | Upper bound on the insert → delete distance, in rows |
| `-Dseed` | `42` | RNG seed |

### Master Node
The Master Node (`kafka-master`) runs a gRPC service that aggregates partition summaries from all consumer instances. Each consumer periodically reports its partition state (file and column UCC candidates with violation counts) to the master node, which consolidates these reports to provide a global view of the system. The master node is essential for coordinating across multiple consumer partitions and generating final UCC determination across the entire dataset.

The producer also publishes one `FdRecord` per row and determinant column to `debezium.fds`. The Kafka key contains the file, determinant column, and determinant value, so every occurrence relevant to one FD determinant is processed by the same partition. The consumer keeps RHS occurrence counts per determinant value, updates the number of violating determinant values for each directed column pair as inserts and deletes arrive, and persists both in RocksDB. Partition snapshots travel to the master over gRPC; the master prints current FD candidates and violation counts using the latest snapshots currently reported, and refreshes the output as each partition reports. Results can change as additional partition snapshots arrive. Snapshots are sent on partition assignment and after each consumed batch.

## Prerequisites

- Docker & Docker Compose
- JDK 21 + Maven 3.8+

## Running it

Build a workload once per dataset, then start Kafka, the master node, the consumer(s), and replay.

Each step starts from the repo root, so steps 2–5 can each have their own terminal.

```bash
# 0. Workload — compile data/TPCH into data/TPCH-workload (one-off per dataset)
(cd src/modules/workload-generator && mvn clean install && \
    mvn exec:java -Dexec.mainClass=com.linkmonitor.workload.WorkloadGenerator \
        -DinputDir=../../../data/TPCH)

# 1. Kafka broker
(cd src/modules/kafka && docker compose up -d)

# 2. Master Node (gRPC server aggregating partition summaries)
cd src/modules/kafka-master
mvn clean install
mvn exec:java -Dexec.mainClass=com.linkmonitor.master.MasterNode

# 3. Consumer (joins group link-monitor-group, persists state to a Docker volume)
cd src/modules/kafka-consumer
docker compose build && docker compose up
docker logs -f link-monitor-consumer    # use -d above; if you want to watch

# 4. Producer — replays a workload directory (or pass -DdataDir=<path>)
cd src/modules/kafka-producer
mvn clean install
mvn exec:java -Dexec.mainClass=com.linkmonitor.kafka.producer.Producer

# 5. Frontend — dependency viewer (needs Bun); starts the gRPC proxy and the Vite dev server
cd src/modules/frontend
cp .env.example .env    # optional: the defaults point at a local master
bun install
bun run dev
```

The frontend shows the dependencies the master currently considers valid, refreshed every second. Browsers can't call gRPC, so `bun run dev` also starts a small proxy (`server/proxy.ts`, port 3001) that calls the master's `GetDependencies` and returns JSON; Vite forwards `/api` to it. Point the proxy at a different master with `MASTER_GRPC_HOST` / `MASTER_GRPC_PORT`, or move it with `PROXY_PORT`, in `.env` (see `.env.example`). Vite prints the page's URL (http://localhost:5173 unless that port is taken).

The producer replays workloads only; pointing `-DdataDir` at a raw dataset fails fast with a message telling you to generate one first. It takes `-DbatchSize` (default 1000) and `-DflushPerBatch` (default true), and prints a summary of operations replayed, delta messages sent, values cancelled within a batch, and throughput. Changing `batchSize` never changes the consumer's final state — but replaying into a topic that already holds a workload does, so reset with `scripts/reset.sh` before each run.

Tear everything down with `docker compose down` in each of `kafka/`, `kafka-master/`, and `kafka-consumer/`.

## Rerun from scratch

To swap in a new dataset (or replay the algorithm from offset zero), wipe the consumer's RocksDB volume and recreate the Kafka topic. The producer recreates the topic on its next run.

All paths below are from the repo root. `scripts/reset.sh` does the teardown in one step.

```bash
# Stop the consumer and drop its RocksDB volume (the master node runs via Maven,
# so there is no container to stop), then delete the Kafka topics.
./scripts/reset.sh

# Only when swapping in a new dataset — build its workload first
(cd src/modules/workload-generator && \
    mvn exec:java -Dexec.mainClass=com.linkmonitor.workload.WorkloadGenerator \
        -DinputDir=../../../data/<dataset>)

# Restart master node and consumer
(cd src/modules/kafka-master && mvn exec:java -Dexec.mainClass=com.linkmonitor.master.MasterNode &)
(cd src/modules/kafka-consumer && docker compose up -d)

# Replay
(cd src/modules/kafka-producer && \
    mvn exec:java -Dexec.mainClass=com.linkmonitor.kafka.producer.Producer \
        -DdataDir=../../../data/<dataset>-workload)
```
Resetting the Kafka consumer-group offset is **not** required: deleting and recreating the topic invalidates the group's stored offset, and `auto.offset.reset=earliest` makes the consumer read from offset 0 of the fresh topic.
