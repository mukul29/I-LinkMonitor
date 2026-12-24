# I-LinkMonitor

Incremental discovery of unary **UCCs**, **FDs** and **INDs** over a stream of row inserts and deletes. A dataset is turned into a replayable workload, streamed through Kafka, counted per partition by the consumers, and combined by a master node that keeps the current set of valid dependencies.

## How it works

```
data/<set>/*.csv -> workload-generator -> data/<set>-workload/*.csv -> producer -> Kafka -> consumer(s) -> master -> frontend
                                                                           |                                  ^
                                                                           +--------- catalog (gRPC) ---------+
```

| Module | Role |
| --- | --- |
| `workload-generator` | Turns each CSV into an operation log: every row becomes an insert (`op=i`), and a fraction of rows are deleted again (`op=d`) a random number of rows later. Deterministic for a given seed, so runs are reproducible and test cases can be written by hand. |
| `kafka-producer` | Registers the file and column names (the catalog) with the master, then replays a workload in batches to two topics: `debezium.ucc_ind` (per value: signed counts per column, keyed by the value) and `debezium.fds` (per row and left-hand column, keyed by file, column and value). Equal keys land in the same partition, so each partition sees every occurrence of its values. The batch size affects speed only, never results. `--dependencies` chooses which types a run discovers (default: all three); the choice travels with the catalog, so the consumer, master and frontend follow it. An FD-only run sends no `debezium.ucc_ind` messages at all. |
| `kafka-consumer` | Keeps per-partition state in RocksDB and reports counts to the master after each batch: duplicates per column (UCC), distinct values per column and shared values per column pair (IND), and violating left-hand values per column pair (FD). |
| `kafka-master` | Starts every candidate from the catalog as valid, sums the partitions' latest counts and rechecks only what changed. A UCC holds when no value repeats, an FD when no left-hand value maps to two right-hand values, and A ⊆ B when every distinct value of A is shared with B. Logs each change and serves the current set over gRPC. |
| `frontend` | A React page showing the current dependencies, through a small Bun proxy (browsers can't call gRPC). |

The master keeps its state in memory and assumes a fresh start: restart it whenever you reset.

## Prerequisites

JDK 21, Maven, Docker (for Kafka) and Bun (for the frontend). Datasets go in `data/<name>/` (git-ignored) as semicolon-separated CSVs with a header row.

## Running

Build the jars once, and again after changes:

```bash
for m in workload-generator kafka-master kafka-producer kafka-consumer; do
    (cd src/modules/$m && mvn clean package)
done
```

Each jar takes its settings as arguments; `--help` lists them with their defaults. Run jars from their module directory, since the default paths are relative to it. Every block below starts from the repository root.

Once per dataset, turn `data/WDC` into `data/WDC-workload`:

```bash
cd src/modules/workload-generator
java -jar target/workload-generator.jar --inputDir ../../../data/WDC
```

Start Kafka:

```bash
docker compose -f src/modules/kafka/docker-compose.yml up -d
```

Then each in its own terminal, in this order:

```bash
cd src/modules/kafka-master
java -jar target/master.jar
```

```bash
cd src/modules/kafka-producer
java -jar target/producer.jar --dataDir ../../../data/WDC-workload
```

```bash
cd src/modules/kafka-consumer
java -jar target/consumer.jar
```

```bash
cd src/modules/frontend
bun install
bun run dev
```

Once Vite starts, open [http://localhost:5173](http://localhost:5173) in your browser. If Vite selects a different port, use the local URL it prints.

The order matters: the master needs the catalog before any data arrives (the producer won't send without it), and the producer creates the topics with 6 partitions before the consumer subscribes. The frontend's settings go in `src/modules/frontend/.env` (template: `.env.example`).

To run the consumer in Docker instead: `docker compose -f src/modules/kafka-consumer/docker-compose.yml up --build`. Its arguments are in that `docker-compose.yml`, and its state lives in a Docker volume.

## Running on several machines

Kafka and the master run on one machine; consumers can run on any. Start Kafka with `LAN_HOST` set to its machine's network address, which the broker then advertises to other machines (by default it advertises `localhost`):

```bash
LAN_HOST=192.168.0.17 docker compose -f src/modules/kafka/docker-compose.yml up -d
```

Clients on that machine use `localhost:9092`, others `<LAN_HOST>:9094`. Changing `LAN_HOST` recreates the container and drops the topics.

A partition's state stays with the consumer that read it, so each consumer reads a fixed `--partitionRange`. The ranges must cover every partition without overlap; the producer's `--partitions` sets the count only for topics it creates. For 24 partitions on two machines:

```bash
# On the Kafka machine
cd src/modules/kafka-consumer
java -jar target/consumer.jar --threads 12 --partitionRange 0-11
```

```bash
# On the other machine
cd src/modules/kafka-consumer
java -jar target/consumer.jar --threads 12 --partitionRange 12-23 --bootstrapServers <LAN_HOST>:9094 --masterHost <LAN_HOST>
```

The Kafka machine must accept connections on ports 9094 (Kafka) and 50051 (master). `scripts/reset.sh` clears only its own machine's consumer state; elsewhere, delete `src/modules/kafka-consumer/state` before the next run.

### Kafka and the master under WSL2

Incoming connections stop at Windows unless forwarded into WSL. In an administrator PowerShell:

```powershell
wsl hostname -I                     # WSL's internal address, e.g. 172.x.x.x
netsh interface portproxy add v4tov4 listenport=9094 listenaddress=0.0.0.0 connectport=9094 connectaddress=<WSL address>
netsh interface portproxy add v4tov4 listenport=50051 listenaddress=0.0.0.0 connectport=50051 connectaddress=<WSL address>
New-NetFirewallRule -DisplayName "LinkMonitor" -Direction Inbound -Protocol TCP -LocalPort 9094,50051 -Action Allow
```

## Resetting between runs

The reset script deletes the project's Kafka topics and clears local consumer state.

```bash
./scripts/reset.sh
```

Then stop the master and start again from the master in the order above. The consumer group needs no reset: the recreated topics start at offset 0, and the consumer reads from the earliest offset.
