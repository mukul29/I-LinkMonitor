# I-LinkMonitor — Project Wiki

> **Real-time Big Data Profiling:** Incremental, partition-coherent discovery of **Unary UCCs**, **Unary INDs**, and **Unary FDs** over streaming inserts and deletes.

---

## 1. Introduction

### What is Data Profiling in Big Data?
Data profiling is the process of automatically analyzing raw datasets to discover their hidden rules and structure—such as which columns are unique IDs, which columns reference other tables, and which columns determine others. In **Big Data**, datasets are huge and constantly changing (rows are inserted and deleted every second), so scanning the entire table from scratch on every change is too slow.

### Motivation & Objective
- **Motivation:** Static profilers waste compute by re-scanning unchanged data whenever rows are inserted or deleted.
- **Objective:** Build a distributed, incremental profiling pipeline that continuously tracks **Unary UCCs**, **Unary INDs**, and **Unary FDs** over a live stream of row operations—scaling across multiple threads and machines while showing live results on a web dashboard.

### Quick Primer (In Simple Words)
Assume we have tables like `Students(StudentID, Name, ZipCode, City)` and `Enrollments(StudentID, Course)`:

| Dependency Type | Plain-English Meaning | Example | When Does It Break (Default/Violation)? |
| --- | --- | --- | --- |
| **Unary UCC** *(Unique Column Combination)* | A single column where **every value is unique** (no duplicates). | `Students.StudentID` | A `StudentID` appears in **more than 1 row** (`count > 1`). |
| **Unary IND** *(Inclusion Dependency)* | Every distinct value in column `A` **also exists** in column `B` (`A ⊆ B`, like a Foreign Key). | `Enrollments.StudentID ⊆ Students.StudentID` | `Enrollments` has a `StudentID` that is **not** in `Students`. |
| **Unary FD** *(Functional Dependency)* | Knowing column `A` **uniquely determines** column `B` (`A → B`). | `ZipCode → City` | The same `ZipCode` maps to **2 or more** different `City` values. |

> **Core Idea (Optimistic Start):** An empty table has zero duplicates or conflicts, so every candidate rule starts **valid** at the Master. As inserts and deletes stream in, rules flip to *violated* when counter-examples appear—and flip **back to valid** if deletes later remove all violations.

---

## 2. Foundation (Tech Used & Why)

### Tech Stack
| Layer | Technology | Role |
| --- | --- | --- |
| **Core Language & Build** | Java 21, Maven | Producer, Consumer, Master, Workload Generator |
| **Streaming Backbone** | Apache Kafka 3.8.0 (KRaft, Docker) | Partitioned event streaming (`debezium.ucc_ind`, `debezium.fds`) |
| **Local State Store** | RocksDB 9.11.2 (`rocksdbjni`) | Fast embedded key-value store per partition |
| **Serialization & RPC** | Protocol Buffers 4.33.5, gRPC 1.82.2 | Compact binary messages & consumer-to-master RPC |
| **Performance & CLI** | FastUtil 8.5.18, JCommander 3.0, Lombok | Low-overhead primitive collections & CLI flags |
| **Frontend & Proxy** | React 19, TypeScript, Vite 8, Bun | Live dependency dashboard + gRPC-to-HTTP proxy |

### Why Apache Kafka? (Topics, Partitions & Pros)
- **What is a Topic?** A named stream/channel where the Producer writes events and Consumers read them. We use two topics: `debezium.ucc_ind` (for Unary UCC & Unary IND) and `debezium.fds` (for Unary FD).
- **What is a Partition?** Each topic is split into parallel lanes called **partitions** (e.g., 6 or 24 partitions). Different consumer threads or even different computers on a LAN can process different partitions at the same time.
- **Pros:**
  1. **Key-based routing:** Messages with the same Kafka key *always* go to the exact same partition.
  2. **Horizontal scaling:** Add more threads or machines to process more partitions in parallel.
  3. **Decoupling & durability:** Producer and Consumers work independently at their own speeds without losing events.

### Why gRPC + Protocol Buffers?
- **Smaller message size:** Instead of sending bulky text/JSON with repeated column names, Protocol Buffers pack data into compact binary bytes. We also map long file/column names to small integer IDs (`file_id`, `column_id`) once via the Master catalog.
- **Faster communication:** gRPC runs over HTTP/2 with strongly typed contracts (`.proto` files), making **Producer → Master**, **Consumer → Master**, and **Master → Frontend** updates fast and type-safe.

---

## 3. Related Work

| Approach | Examples | Strength | Gap Addressed by I-LinkMonitor |
| --- | --- | --- | --- |
| **Static / Batch Profilers** | Metanome, HyFD, BINDER, Spider | High accuracy on static snapshots | Must re-scan the entire dataset when rows change |
| **Incremental Profilers** | Dynamic inverted-index & diff-set algorithms | Updates dependencies without full rescans | Mostly single-node; hard to scale across machines |
| **I-LinkMonitor** | — | Key-coherent Kafka partitioning + RocksDB + gRPC delta Master | Scales across threads & LAN nodes with live UI updates |

---

## 4. Project Scope

- **In Scope:** Unary UCC, IND, and FD discovery over insert (`op=i`) and delete (`op=d`) streams; deterministic workload replay; selective runs (`--dependencies`); single-machine multi-threading & multi-machine LAN execution; live React UI.
- **Out of Scope:** Multi-column (*n*-ary) dependencies, automatic data cleaning/repair, multi-broker Kafka replication.

---

## 5. Methodology

```mermaid
flowchart LR
  CSV[Raw CSVs] --> WG[workload-generator]
  WG --> WL[Workload CSVs]
  WL --> P[kafka-producer]
  P -->|1. Register Catalog via gRPC| M[kafka-master]
  P -->|2. debezium.ucc_ind| K[Kafka Partitions]
  P -->|2. debezium.fds| K
  K --> C[kafka-consumer threads + RocksDB]
  C -->|3. Partition Snapshots via gRPC| M
  M -->|4. Combine & Final Check| PX[Bun Proxy]
  PX --> UI[React Frontend]
```

---


### 5.1 Shared Execution Pipeline (`Workload → Producer → Kafka → Consumer → Master → Frontend`)

0. **Workload Generator — Deterministic Insert/Delete Streams**
   - **Logic:** Converts raw semicolon-separated CSVs (`;`) into self-contained, double-quoted Change Data Capture (CDC) logs (`QuoteMode.ALL`) by prepending a leading **`op`** column (`"op";"Col1";"Col2";...`). Each row is written as an **insert (`"i"`)**, and a fraction `--deleteRate` (default `0.1`, or `0` for insert-only runs like `TPCH-inserts`) is scheduled as a matching **delete (`"d"`)** carrying the full row `1` to `--maxGap` (`500,000`) rows later (clamped within EOF), controlled by `--seed` (`42`). Headerless files (`--hasHeader false`) receive generated column names `Attr_1 ... Attr_n`. When the Producer's `TableStream` reads the workload, it strips `op` (so `op` is never profiled as a data column) and converts `"i" → +1` / `"d" → -1` (for `InvertedIndexDelta`) or `is_delete = false / true` (for `FdRecord`).
   - **Why / How It Helps:** Carrying the full row in `"d"` records keeps the Producer stateless, deterministic seeding makes every run reproducible across batch sizes, and separating `op` from schema columns keeps dependency candidates clean.
   - **Implementation:** [`WorkloadGenerator#generate`](src/modules/workload-generator/src/main/java/com/linkmonitor/workload/WorkloadGenerator.java#L92-L162) · [`TableStream`](src/modules/kafka-producer/src/main/java/com/linkmonitor/kafka/producer/TableStream.java#L53-L92)

1. **Producer — Catalog Registration & Round-Robin Batching**
   - **Logic:** Before sending data, the Producer registers all file names, column names, integer IDs, and selected `--dependencies` with the Master over gRPC (`CatalogServiceImpl`). It then creates the required Kafka topics (`--partitions`, default `6`) and streams all CSV files in **round-robin** batches (`--batchSize`, default `1000`).
   - **Why / How It Helps:** Small integer IDs (`file_id`, `column_id`) replace long strings to shrink wire messages, while round-robin interleaving lets cross-table INDs update dynamically instead of waiting for one full table to finish before the next starts.
   - **Implementation:** [`Producer#buildCatalog`](src/modules/kafka-producer/src/main/java/com/linkmonitor/kafka/producer/Producer.java#L158-L181) · [`Producer#main`](src/modules/kafka-producer/src/main/java/com/linkmonitor/kafka/producer/Producer.java#L290-L309)

2. **Kafka — Key-Coherent Partitioning**
   - **Logic:** The Producer publishes Protobuf byte payloads to `debezium.ucc_ind` or `debezium.fds` with deterministic string keys. Kafka hashes each key so identical keys always land in the same partition (consumers disable auto-topic creation so partition counts always match).
   - **Why / How It Helps:** Each Consumer partition sees 100% of the history for its assigned keys, allowing worker threads and LAN machines to run independently without cross-partition coordination.
   - **Implementation:** [`Producer#flushBatch`](src/modules/kafka-producer/src/main/java/com/linkmonitor/kafka/producer/Producer.java#L43-L136)

3. **Consumer — Fixed Partition Ownership, Batch Prefetch & Atomic RocksDB Flush**
   - **Logic:**
     - **Fixed Ownership:** Workers use `consumer.assign()` (not group `subscribe()`) to pin each partition to a fixed thread/machine (`stateDir/<topic>-<partition>`).
     - **Batch Prefetch:** Before processing a poll batch, `CompositeTopicHandler#prepareBatch` (plus `IndHandler#prepareMessages`) and `FdsHandler#prepareBatch` fetch all needed RocksDB keys in **one** `multiGet` call.
     - **Shared Engine (`debezium.ucc_ind`):** `CompositeTopicHandler` parses each `InvertedIndexDelta` **once** and runs `FrequencyProcessor.process()` to emit a `FrequencyTransition(oldCount, newCount)` shared by both `IndHandler` and `UccHandler`.
     - **Atomic Flush:** `WriteContext#flush` writes the RocksDB `WriteBatch` and the partition's recovery offset atomically together (while `consumer.commitAsync` updates Kafka for lag tracking only).
   - **Why / How It Helps:** `assign()` prevents Kafka rebalances from separating a partition from its local RocksDB disk files; `multiGet` eliminates thousands of per-record disk reads; sharing `FrequencyProcessor` avoids double-parsing/double-counting; atomic RocksDB offsets prevent lost or double-counted messages on restart.
   - **Implementation:** [`ConsumerWorker#run`](src/modules/kafka-consumer/src/main/java/com/linkmonitor/kafka/consumer/ConsumerWorker.java#L128-L180) · [`CompositeTopicHandler`](src/modules/kafka-consumer/src/main/java/com/linkmonitor/kafka/consumer/handler/common/CompositeTopicHandler.java#L34-L71) · [`FrequencyProcessor`](src/modules/kafka-consumer/src/main/java/com/linkmonitor/kafka/consumer/handler/common/FrequencyProcessor.java#L19-L25) · [`WriteContext#flush`](src/modules/kafka-consumer/src/main/java/com/linkmonitor/kafka/consumer/store/WriteContext.java#L115-L129)

4. **Master & Frontend — Incremental gRPC Snapshots, Delta Resolution & Live Polling**
   - **Logic:** A partition sends a full summary on startup and **incremental** summaries (`UnreportedChanges`—only changed keys with their new absolute counts) every `--reportInterval` (default `500 ms`) or immediately when caught up. The Master (`PartitionSummaryServiceImpl`) updates global totals using `diff = reported - previousForPartition` (`applyReported`), rechecks *only* affected candidates, and bumps `version` whenever a verdict flips. The React UI polls the Bun gRPC proxy every `1000 ms` and skips re-renders if `version` is unchanged (listing INDs up to `IND_LIST_LIMIT = 10,000` unless filtered by file).
   - **Why / How It Helps:** Sending only changed counters keeps gRPC payloads tiny, delta math avoids re-summing all partitions on every update, and `version` gating keeps the UI smooth even on wide datasets.
   - **Implementation:** [`ConsumerWorker#reportDue`](src/modules/kafka-consumer/src/main/java/com/linkmonitor/kafka/consumer/ConsumerWorker.java#L273-L314) · [`PartitionSummaryServiceImpl`](src/modules/kafka-master/src/main/java/com/linkmonitor/master/PartitionSummaryServiceImpl.java#L167-L420) · [`proxy.ts`](src/modules/frontend/server/proxy.ts#L22-L52)

---

### 5.2 Unary IND (Inclusion Dependencies: `A ⊆ B`)

- **Message & State Format:**
  | Layer | Key | Value | Example |
  | --- | --- | --- | --- |
  | **Kafka (`debezium.ucc_ind`)** | `value` (`String`) | `InvertedIndexDelta` (Protobuf bytes) | Key: `"CS101"` → `{ file_id: 2, value: "CS101", column_deltas: { 1: +1 } }` |
  | **RocksDB (`0x01` Count)** | `[0x01 \| (file_id, col_id) \| value]` | `int32` row count | `"CS101"` in `attr(2,1)` → `1` |
  | **RocksDB (`0x03` Membership)** | `[0x03 \| value]` | Sorted list of `int64` `(file_id, col_id)` | `"CS101"` → `[attr(1,0), attr(2,1)]` |
  | **RocksDB (`0x04` Intersection)** | `[0x04 \| attr_small \| attr_large]` | `int32` shared distinct values | `(attr(1,0), attr(2,1))` → `45` |
  | **RocksDB (`0x05` Distinct)** | `[0x05 \| attr]` | `int32` distinct values in `attr` | `attr(2,1)` → `45` |

- **Logic We Used (`Producer → Kafka → Consumer → Master → Frontend`):**
  1. **Producer:** Folds all rows in a batch into `deltas[value][columnId]` (`+1` insert, `-1` delete). All columns in that table sharing `value` pack into **one** `InvertedIndexDelta` message, and same-batch `+1/-1` pairs cancel to `0` (never sent).
  2. **Kafka:** Publishes to `debezium.ucc_ind` with **Key = `value`** (e.g., `"CS101"`). Every occurrence of `"CS101"` across *all* tables routes to the same partition.
  3. **Consumer (`IndHandler`):** `FrequencyProcessor` updates the `0x01` count and emits `FrequencyTransition(oldCount, newCount)`. `IndHandler` reacts **only** when a value enters (`old <= 0 && new > 0`) or leaves (`old > 0 && new <= 0`) an attribute—updating `0x03` membership and in-memory `distinct(A)` (`0x05`) and `shared(A, B)` (`0x04`) counters, which flush once at batch end (`IndWriteContext#stageChanges`).
  4. **Master & Frontend:** Master sums `distinct(A)` and `shared(A, B)` across all partitions. `A ⊆ B` holds iff `sum(distinct(A)) == sum(shared(A, B))` (an empty column `A` holds vacuously). Live results render in `IndView.tsx`.
- **Why We Used It / How It Helps:**
  - Counting what is **shared** (intersection) rather than what is missing means a partition only updates attributes that actually contain `value`—no cross-partition communication or back-filling is ever needed.
- **Implementation:**
  - Producer & Schema: [`Producer#flushBatch`](src/modules/kafka-producer/src/main/java/com/linkmonitor/kafka/producer/Producer.java#L60-L80) · [`InvertedIndexDelta`](src/modules/kafka-producer/src/main/protobuf/link_event.proto#L22-L26)
  - Consumer & Keys: [`IndHandler`](src/modules/kafka-consumer/src/main/java/com/linkmonitor/kafka/consumer/handler/ind/IndHandler.java) · [`IndWriteContext`](src/modules/kafka-consumer/src/main/java/com/linkmonitor/kafka/consumer/handler/ind/IndWriteContext.java) · [`StateKeys`](src/modules/kafka-consumer/src/main/java/com/linkmonitor/kafka/consumer/handler/common/StateKeys.java#L21-L32)
  - Master & UI: [`PartitionSummaryServiceImpl#recheckInds`](src/modules/kafka-master/src/main/java/com/linkmonitor/master/PartitionSummaryServiceImpl.java#L371-L403) · [`IndView.tsx`](src/modules/frontend/src/components/IndView.tsx)

---

### 5.3 Unary FD (Functional Dependencies: `A → B`)

- **Message & State Format:**
  | Layer | Key | Value | Example |
  | --- | --- | --- | --- |
  | **Kafka (`debezium.fds`)** | `"<file_id>:<lhs_col_id>:<lhs_value>"` (`String`) | `FdRecord` (Protobuf bytes) | Key: `"1:0:10001"` → `{ file_id: 1, lhs_column_id: 0, lhs_value: "10001", rhs_columns: { 1: "NYC" }, is_delete: false }` |
  | **RocksDB (`0x06` FD Pair)** | `[0x06 \| file \| lhs \| rhs \| lhs_len \| lhs_val \| rhs_val]` | `int32` pair count | `("10001", "NYC")` → `3` |
  | **RocksDB (`0x08` FD Distinct)** | `[0x08 \| file \| lhs \| rhs \| lhs_val]` | `int32` distinct RHS values | `"10001"` → `2` (violates!) |
  | **RocksDB (`0x07` FD Violation)** | `[0x07 \| file \| lhs \| rhs]` | `int32` violating LHS values | `(col 0 → col 1)` → `1` |

- **Logic We Used (`Producer → Kafka → Consumer → Master → Frontend`):**
  1. **Producer:** Unlike `InvertedIndexDelta`, FDs are row-oriented without batch cancellation: for each row (`op=i` → `is_delete=false`, `op=d` → `is_delete=true`) and each candidate left-hand column `lhs_column_id`, the Producer emits an `FdRecord` carrying `lhs_value` and all other columns in `rhs_columns`.
  2. **Kafka:** Publishes to `debezium.fds` with **Key = `"<file_id>:<lhs_column_id>:<lhs_value>"`**. Every row sharing the same LHS value (e.g., `ZipCode = "10001"`) routes to the exact same partition.
  3. **Consumer (`FdsHandler`):** Updates the RocksDB **Pair count** (`0x06`, length-prefixed so `("ab","c")` and `("a","bc")` never collide) and **Distinct RHS count** (`0x08`) for each `(A → B)` pair—deleting keys when counts drop to `0`. When pair count crosses `0 ↔ 1`, `distinct` shifts by `±1`; when `distinct` crosses `1 → 2`, `"10001"` violates `A → B` (**violation `+1`**), and dropping `2 → 1` clears it (**violation `-1`**).
  4. **Master & Frontend:** Master sums FD violation counts across all partitions. If `totalViolations == 0`, `A → B` is **valid** and displayed on `FdView.tsx`.
- **Why We Used It / How It Helps:**
  - Keying by `(file, lhsCol, lhsVal)` isolates each LHS value's RHS history onto a single partition, so each consumer thread checks FD violations in `O(1)` RocksDB lookups without cross-partition joins.
- **Implementation:**
  - Producer & Schema: [`Producer#emitFdEvents`](src/modules/kafka-producer/src/main/java/com/linkmonitor/kafka/producer/Producer.java#L93-L136) · [`FdRecord`](src/modules/kafka-producer/src/main/protobuf/link_event.proto#L28-L35)
  - Consumer & Keys: [`FdsHandler`](src/modules/kafka-consumer/src/main/java/com/linkmonitor/kafka/consumer/handler/fds/FdsHandler.java) · [`FdsWriteContext`](src/modules/kafka-consumer/src/main/java/com/linkmonitor/kafka/consumer/handler/fds/FdsWriteContext.java) · [`FdsKeys`](src/modules/kafka-consumer/src/main/java/com/linkmonitor/kafka/consumer/handler/fds/FdsKeys.java)
  - Master & UI: [`PartitionSummaryServiceImpl#recheckFds`](src/modules/kafka-master/src/main/java/com/linkmonitor/master/PartitionSummaryServiceImpl.java#L335-L344) · [`FdView.tsx`](src/modules/frontend/src/components/FdView.tsx)

---

### 5.4 Unary UCC (Unique Column Combinations)

- **Message & State Format:**
  | Layer | Key | Value | Example |
  | --- | --- | --- | --- |
  | **Kafka (`debezium.ucc_ind`)** | `value` (`String`) | `InvertedIndexDelta` (Protobuf bytes) | Key: `"Alice"` → `{ file_id: 1, value: "Alice", column_deltas: { 0: +1 } }` |
  | **RocksDB (`0x01` Count)** | `[0x01 \| (file_id, col_id) \| value]` | `int32` row count | `"Alice"` in col `0` → `2` |
  | **RocksDB (`0x02` Violation)** | `[0x02 \| (file_id, col_id)]` | `int32` violating values (`count > 1`) | Col `0` → `1` |

- **Logic We Used (`Producer → Kafka → Consumer → Master → Frontend`):**
  1. **Producer:** Uses the **exact same** batch-folded `InvertedIndexDelta` Protobuf message (`+1`/`-1` deltas, canceling same-batch `0`s) shared directly with IND.
  2. **Kafka:** Publishes to `debezium.ucc_ind` with **Key = `value`** (e.g., `"Alice"`). Every occurrence of `"Alice"` always lands in the same partition.
  3. **Consumer (`UccHandler`):** Reads `FrequencyTransition(oldCount, newCount)` from `FrequencyProcessor`. If `oldCount <= 1 && newCount > 1`, `"Alice"` just became a duplicate → **violation count `+1`** (`0x02`). If `oldCount > 1 && newCount <= 1`, the duplicate cleared → **violation count `-1`**.
  4. **Master & Frontend:** Master sums violation counts across all partitions for each column. If `totalViolations == 0`, the column is a **valid UCC**; otherwise it is flagged on `UccView.tsx`.
- **Why We Used It / How It Helps:**
  - Keying by `value` lets every partition detect duplicates **100% independently**, while sharing `debezium.ucc_ind` and `FrequencyProcessor` with IND halves Kafka traffic and RocksDB count writes.
- **Implementation:**
  - Producer & Schema: [`Producer#flushBatch`](src/modules/kafka-producer/src/main/java/com/linkmonitor/kafka/producer/Producer.java#L60-L80) · [`InvertedIndexDelta`](src/modules/kafka-producer/src/main/protobuf/link_event.proto#L22-L26)
  - Consumer & Keys: [`UccHandler#handle`](src/modules/kafka-consumer/src/main/java/com/linkmonitor/kafka/consumer/handler/ucc/UccHandler.java#L24-L70) · [`StateKeys`](src/modules/kafka-consumer/src/main/java/com/linkmonitor/kafka/consumer/handler/common/StateKeys.java#L15-L20)
  - Master & UI: [`PartitionSummaryServiceImpl#recheckUccs`](src/modules/kafka-master/src/main/java/com/linkmonitor/master/PartitionSummaryServiceImpl.java#L347-L356) · [`UccView.tsx`](src/modules/frontend/src/components/UccView.tsx)

---

## 6. Setup

### Prerequisites
- **JDK 21**, **Maven**, **Docker** (with Compose), **Bun**

> **Tip (`--help`):** Every runnable JAR (`workload-generator.jar`, `master.jar`, `producer.jar`, `consumer.jar`) supports `--help` to print all supported flags and defaults:
> ```bash
> java -jar target/<module>.jar --help
> ```

### 6.1 Pull & Build
```bash
git clone git@github.com:mukul29/I-LinkMonitor.git
cd I-LinkMonitor
git pull

for m in workload-generator kafka-master kafka-producer kafka-consumer; do
    (cd src/modules/$m && mvn clean package)
done
```

### 6.2 Generate Workload (once per dataset)
Place your semicolon-separated CSV dataset inside `data/<dataset_name>/` (or any directory), then convert it into an insert/delete workload. Each output row starts with a prepended **`"op"`** column (**`"i"`** = insert, **`"d"`** = delete with full row). Outputs go to `<path_to_raw_csv_dir>-workload` by default (override with `--outputDir`):
```bash
cd src/modules/workload-generator
java -jar target/workload-generator.jar --help
java -jar target/workload-generator.jar --inputDir <path_to_raw_csv_dir>
# Example (WDC with default 10% deletes):
#   java -jar target/workload-generator.jar --inputDir ../../../data/WDC
# Example (inserts-only workload like TPCH-inserts):
#   java -jar target/workload-generator.jar --inputDir <path_to_raw_tpch_dir> --deleteRate 0 --outputDir ../../../data/TPCH-inserts
```
- **Useful Flags:** `--deleteRate` (default `0.1`), `--maxGap` (default `500000` rows), `--seed` (default `42`), `--hasHeader` (default `true`).

### 6.3 Start Kafka (Docker)
```bash
# Single machine
docker compose -f src/modules/kafka/docker-compose.yml up -d

# Multi-machine LAN (replace <host_lan_ip> with this machine's LAN IP)
LAN_HOST=<host_lan_ip> docker compose -f src/modules/kafka/docker-compose.yml up -d
```

### 6.4 Run Master → Producer → Consumer → Frontend
Start each module from its directory in a separate terminal (**order matters** so the Master receives the catalog and Kafka topics exist before consumers read partition metadata):

```bash
# 1. Master (add --help to inspect port options)
cd src/modules/kafka-master
java -jar target/master.jar --help
java -jar target/master.jar

# 2. Producer (add --help to see --dependencies, --batchSize, --partitions, etc.)
cd src/modules/kafka-producer
java -jar target/producer.jar --help
java -jar target/producer.jar --dataDir <path_to_workload_dir>
# Example: --dataDir ../../../data/<dataset_name>-workload

# 3. Consumer (JAR — add --help to see --threads, --partitionRange, --stateDir, etc.)
cd src/modules/kafka-consumer
java -jar target/consumer.jar --help
java -jar target/consumer.jar --threads <num_threads>

# 3b. Consumer (Docker alternative — edit args in docker-compose.yml)
docker compose -f src/modules/kafka-consumer/docker-compose.yml up --build

# 4. Frontend (configure src/modules/frontend/.env from .env.example if needed)
cd src/modules/frontend
bun install && bun run dev   # Opens at http://localhost:<vite_port> (default 5173)
```

### 6.5 Multi-Machine LAN Consumers
Ensure the Producer creates enough partitions (`--partitions <total_partitions>`), then split `--partitionRange` without overlap across machines (all hosts must reach Kafka on port `9094` and Master on port `50051`):
```bash
# Host A (Kafka + Master machine)
cd src/modules/kafka-consumer
java -jar target/consumer.jar --threads <num_threads> --partitionRange <start_a>-<end_a>

# Host B (Remote machine on the same LAN)
cd src/modules/kafka-consumer
java -jar target/consumer.jar --threads <num_threads> --partitionRange <start_b>-<end_b> \
  --bootstrapServers <host_lan_ip>:9094 --masterHost <host_lan_ip>
# Example for 24 partitions across 2 machines: 0-11 on Host A, 12-23 on Host B
```

### 6.6 Reset Between Runs (Full Wipe)
```bash
./scripts/reset.sh   # Deletes Kafka topics, Docker consumer volume, and local RocksDB state
```
Restart `master.jar` as well so its in-memory state starts fresh.

### 6.7 Re-running Consumer Thread Tests on Existing Kafka Data
To run the Producer **once** and benchmark multiple consumer `--threads` counts from offset `0` (do **not** run `reset.sh`, as it deletes the topics):

```bash
# 1. Wipe ONLY the consumer's RocksDB state (an empty store auto-seeks Kafka to offset 0)
rm -rf src/modules/kafka-consumer/state/*

# 2. Restart Master in its terminal
cd src/modules/kafka-master && java -jar target/master.jar

# 3. Re-register catalog without re-sending data (use the same --dataDir / --dependencies / --partitions)
cd src/modules/kafka-producer
java -jar target/producer.jar --catalogOnly --dataDir <path_to_workload_dir>

# 4. Run Consumer with the next thread count (--stopWhenCaughtUp exits & logs total time)
cd src/modules/kafka-consumer
java -jar target/consumer.jar --threads <num_threads> --stopWhenCaughtUp
```

---

## 7. Results

### 7.1 Single-System Evaluation (`TPCH-inserts`, 16 Partitions)

- **Testbed:** Intel Core i7-10875H @ 2.30 GHz (8 cores / 16 threads), 16 GB RAM.
- **Dataset:** `TPCH-inserts` (`2,860,030` row inserts across 7 tables, `0` deletes, `batchSize = 1,000`, `16` Kafka partitions) — generated via `workload-generator.jar` with `--deleteRate 0` (every row tagged `op="i"`).
- **Memory Isolation:** Due to the `16 GB` RAM constraint (each partition opens a `256 MB` RocksDB block cache), **UCC**, **IND**, and **FD** were benchmarked one dependency type at a time via `--dependencies`.

#### Execution Protocol (Reproducibility)
First, `TPCH-inserts` was generated from raw TPC-H CSVs using `workload-generator.jar` (same tool used for datasets like `WDC`, with `--deleteRate 0` for inserts-only). Then each dependency type followed the same reset-and-replay loop (using `--catalogOnly` between thread counts so `UCC` and `IND` reused the exact same `debezium.ucc_ind` messages in Kafka):
```bash
# Step 0 (once per dataset): Generate workload CSVs with leading "op" column ("i" = insert, "d" = delete)
cd src/modules/workload-generator
java -jar target/workload-generator.jar --inputDir <path_to_raw_tpch_dir> --deleteRate 0 --outputDir ../../../data/TPCH-inserts

# Clean start from repo root (before switching Kafka topic UCC/IND -> FD)
cd ../../..
./scripts/reset.sh
docker compose -f src/modules/kafka/docker-compose.yml up -d

# Terminal 1 (from repo root): Master (restart between every consumer run)
cd src/modules/kafka-master && java -jar target/master.jar

# Terminal 2 (from repo root): Producer (run once per topic, then add --catalogOnly for thread reruns & IND)
cd src/modules/kafka-producer
java -jar target/producer.jar --dataDir ../../../data/TPCH-inserts --dependencies <UCC|IND|FD> --partitions 16

# Terminal 3 (from repo root): Consumer (wipe state before each run to seek back to offset 0)
rm -rf src/modules/kafka-consumer/state/*
cd src/modules/kafka-consumer
java -jar target/consumer.jar --threads <1|8|16> --stopWhenCaughtUp
```

#### Producer Replay Summary
| Topic / Run | Source Ops | Kafka Messages Emitted | Elapsed (s) | Producer Throughput |
| --- | --- | --- | --- | --- |
| **UCC / IND (`debezium.ucc_ind`)** | `2,860,030` inserts | `15,955,658` `InvertedIndexDelta` | `27.1 s` | `105,530 ops/s` \| `588,735 msgs/s` |
| **FD (`debezium.fds`)** | `2,860,030` inserts | `32,570,115` `FdRecord` | `118.0 s` | `24,228 ops/s` \| `275,907 msgs/s` |

#### Consumer Scaling Results (1 vs. 8 vs. 16 Threads)
*Active time = first record received to last record processed; Total time = consumer start to `--stopWhenCaughtUp` exit (includes 10 caught-up polls).*

| Dependency | Threads | Partitions / Thread | Active Time (s) | Total Time (s) | Consumer Throughput *(Active)* | Speedup vs. 1T |
| --- | --- | --- | --- | --- | --- | --- |
| **Unary UCC** | `1` | 16 | `102.3 s` | `109.8 s` | `155,969 msgs/s` (`27,957 ops/s`) | `1.00×` |
| **Unary UCC** | `8` | 2 | `38.2 s` | `45.0 s` | `417,687 msgs/s` (`74,870 ops/s`) | `2.68×` |
| **Unary UCC** | `16` | 1 | `29.5 s` | `36.6 s` | `540,870 msgs/s` (`96,950 ops/s`) | **`3.47×`** |
| **Unary IND** | `1` | 16 | `230.5 s` | `239.0 s` | `69,222 msgs/s` (`12,408 ops/s`) | `1.00×` |
| **Unary IND** | `8` | 2 | `52.2 s` | `59.3 s` | `305,664 msgs/s` (`54,790 ops/s`) | `4.42×` |
| **Unary IND** | `16` | 1 | `41.7 s` | `48.9 s` | `382,630 msgs/s` (`68,586 ops/s`) | **`5.53×`** |
| **Unary FD** | `1` | 16 | `2,994.8 s` | `3,025.6 s` | `10,876 msgs/s` (`955 ops/s`) | `1.00×` |
| **Unary FD** | `8` | 2 | `763.5 s` | `779.3 s` | `42,659 msgs/s` (`3,746 ops/s`) | `3.92×` |
| **Unary FD** | `16` | 1 | `651.2 s` | `663.4 s` | `50,016 msgs/s` (`4,392 ops/s`) | **`4.60×`** |

#### Key Observations
- **Strong Multi-Core Scaling (`1 → 8` threads):** Scaling across the 8 physical cores delivers `2.68×` (UCC), `4.42×` (IND), and `3.92×` (FD) speedup.
- **Hyper-Threading Gain (`8 → 16` threads):** Pushing to 16 threads (1 partition/thread) adds another `17%–29%` speedup (`3.47×` UCC, `5.53×` IND, `4.60×` FD overall), bounded by SMT sharing and concurrent RocksDB disk/compaction I/O.
- **Why FD Is Heavier Than UCC/IND:** FD emits `2.04×` more Kafka messages (`32.57M` vs. `15.96M`), and each `FdRecord` updates RocksDB pair + distinct keys for *every* `(lhs → rhs)` column pair in that row (e.g., up to 15 RHS pairs per column in 16-column `lineitem`).

---

### 7.2 Multi-System — Local Network (LAN) *(Pending Execution)*
| Setup | Machines | Threads / Machine | Partition Split | Throughput (msg/s) | Active / Total Time (s) | Network / gRPC Overhead |
| --- | --- | --- | --- | --- | --- | --- |
| **LAN Run 1** | 2 | *TBD* | *TBD* | *TBD* | *TBD* | *TBD* |
| **LAN Run 2** | 3 | *TBD* | *TBD* | *TBD* | *TBD* | *TBD* |

---

## 8. Conclusion and Future Work

### Conclusion
**I-LinkMonitor** shows that Big Data profiling (Unary UCC, IND, and FD) can run incrementally over live streams without full table rescans. On `2.86M` TPC-H operations, partition-parallel processing scales up to **`3.47×` (UCC)**, **`5.53×` (IND)**, and **`4.60×` (FD)** on a single 8-core/16-thread machine, while key-coherent Kafka partitioning, compact Protobuf/gRPC messaging, and RocksDB batch prefetching keep every partition isolated and accurate.

### Future Work

- **Beyond Unary (*n*-ary / Composite Dependencies):**
  - **Composite UCCs & FDs (`{A, B}`, `{A, B} → C`):** Move from single-column checks to lattice-based multi-column discovery (e.g., composite keys like `(L_ORDERKEY, L_LINENUMBER)` in TPC-H `lineitem`), pruning supersets once a minimal rule holds and expanding only when violations appear.
  - **Composite INDs (`(A, B) ⊆ (C, D)`):** Key Kafka messages by hashed multi-column tuple strings to discover composite foreign keys incrementally without cross-partition joins.
  - **Approximate / Relaxed Profiling:** Track violation counts (`> 0`) to surface *near*-dependencies (e.g., `99.9%` valid FDs/UCCs) on noisy real-world Big Data streams.
- **System & Performance Optimizations (From Codebase & Benchmark Analysis):**
  - **Shared RocksDB Block Cache (`StateStore.java`):** Currently every topic partition allocates an independent `256 MB` `LRUCache` (`2 × P` caches when running all 3 dependencies). Sharing one process-wide `LRUCache` + adding a `--blockCacheMb` flag would allow **UCC + IND + FD** to run concurrently within `16 GB` RAM.
  - **Accelerating FD Throughput (`651.2 s` at 16T):** Apply producer-side batch folding to `FdRecord` (similar to `InvertedIndexDelta`), skip already-broken `(lhs → rhs)` pairs on append-only streams (`deleteRate = 0`), and consider column-pair pruning.
  - **Topic-Scoped Master State (`PartitionSummaryServiceImpl.java`):** Key `partitionStates` by `(topic, partitionId)` rather than `partitionId` alone so `debezium.ucc_ind` and `debezium.fds` can scale with independent partition counts.
- **Experiments, Production CDC & Team Lead Alignment:**
  - **Team Lead Review:** Align on research priorities (e.g., *n*-ary expansion vs. RocksDB/FD optimization) with the Team Lead.
  - **Remaining Benchmarks:** Execute the **multi-system LAN tests** (Section 7.2) and **mixed insert/delete runs** (`--deleteRate 0.2`) to measure violation recovery under churn.
  - **Master Checkpointing & Live Debezium CDC:** Persist Master snapshots for crash recovery and plug live database CDC streams (PostgreSQL/MySQL via Debezium) directly into the existing Kafka topics.
