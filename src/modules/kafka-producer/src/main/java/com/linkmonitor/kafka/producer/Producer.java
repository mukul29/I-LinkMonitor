package com.linkmonitor.kafka.producer;

import com.linkmonitor.kafka.producer.serialization.InvertedIndexDeltaSerializer;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;

import java.io.IOException;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.*;
import java.util.concurrent.ExecutionException;

public class Producer {

    // ---------------------------------------------------------------------------
    // CONFIG
    // ---------------------------------------------------------------------------
    private static final String BOOTSTRAP_SERVERS = "localhost:9092";

    private static final String TOPIC_UCC_IND = "debezium.ucc_ind";
    // TODO: FD publishing has a different message shape; skipped for now.
    private static final String TOPIC_FD = "debezium.fds";
    private static final String[] TOPICS = {TOPIC_UCC_IND, TOPIC_FD}; //2 topics now
    private static final int NUM_PARTITIONS = 6;

    // Override via -DdataDir=<path> when invoking mvn exec:java
    private static final String DATA_DIR =
            System.getProperty("dataDir", "../../../data/TPCH");

    // Master node that resolves file/column ids back to names — override with
    // -DmasterHost/-DmasterPort or MASTER_GRPC_HOST/MASTER_GRPC_PORT.
    private static final String MASTER_HOST = System.getProperty("masterHost",
            System.getenv().getOrDefault("MASTER_GRPC_HOST", "localhost"));
    private static final int MASTER_PORT = Integer.parseInt(System.getProperty("masterPort",
            System.getenv().getOrDefault("MASTER_GRPC_PORT", "50051")));

    private static final int    BATCH_SIZE       = 1_000;
    private static final double DELETE_RATE      = 0.1;
    private static final int    DELETE_LAG       = 3;
    private static final double SAME_BATCH_FRAC  = 0.2;
    private static final int    POOL_MAX_ROWS    = 500_000;
    private static final long   SEED             = 42L;
    // ---------------------------------------------------------------------------

    // ---------------------------------------------------------------------------
    // Data types
    // ---------------------------------------------------------------------------
    record CsvRow(int lineNo, Map<String, String> data) {}

    // Sliding-window pool for delete sampling — one instance per (topic × table)
    static class DeletePool {
        final ArrayDeque<List<CsvRow>> buckets = new ArrayDeque<>();
        int total = 0;
        final Set<Integer> deleted = new HashSet<>();
        final Random rng;

        DeletePool(Random rng) { this.rng = rng; }

        void add(List<CsvRow> batch) {
            buckets.addLast(new ArrayList<>(batch));
            total += batch.size();
            while (total > POOL_MAX_ROWS && !buckets.isEmpty()) {
                List<CsvRow> evicted = buckets.removeFirst();
                total -= evicted.size();
                for (CsvRow r : evicted) deleted.remove(r.lineNo());
            }
        }

        List<CsvRow> sampleLagged(int n) {
            int eligibleBuckets = Math.max(0, buckets.size() - DELETE_LAG);
            List<CsvRow> flat = new ArrayList<>();
            int i = 0;
            for (List<CsvRow> bucket : buckets) {
                if (i++ >= eligibleBuckets) break;
                for (CsvRow r : bucket)
                    if (!deleted.contains(r.lineNo())) flat.add(r);
            }
            return sample(flat, n);
        }

        List<CsvRow> sampleCurrent(int n, List<CsvRow> batch) {
            List<CsvRow> eligible = new ArrayList<>();
            for (CsvRow r : batch)
                if (!deleted.contains(r.lineNo())) eligible.add(r);
            return sample(eligible, n);
        }

        // Fisher-Yates partial shuffle — equivalent to Python's random.sample
        private List<CsvRow> sample(List<CsvRow> population, int k) {
            if (k <= 0 || population.isEmpty()) return List.of();
            k = Math.min(k, population.size());
            List<CsvRow> copy = new ArrayList<>(population);
            for (int i = 0; i < k; i++) {
                int j = i + rng.nextInt(copy.size() - i);
                CsvRow tmp = copy.get(i);
                copy.set(i, copy.get(j));
                copy.set(j, tmp);
            }
            return new ArrayList<>(copy.subList(0, k));
        }
    }

    // ---------------------------------------------------------------------------
    // Batch flush — sample deletes once, aggregate (value, column) signed deltas,
    // emit one InvertedIndexDelta per distinct value to TOPIC_UCC_IND.
    // ---------------------------------------------------------------------------
    private static void flushBatch(
            KafkaProducer<String, byte[]> producer,
            TableStream s,
            List<CsvRow> batch) throws Exception {

        DeletePool pool = s.pool;

        int nDeletes = (int) (batch.size() * DELETE_RATE);
        int nSame    = (int) (nDeletes * SAME_BATCH_FRAC);
        int nLagged  = nDeletes - nSame;

        List<CsvRow> laggedDeletes    = pool.sampleLagged(nLagged);
        List<CsvRow> sameBatchDeletes = pool.sampleCurrent(nSame, batch);

        for (CsvRow r : laggedDeletes)    pool.deleted.add(r.lineNo());
        for (CsvRow r : sameBatchDeletes) pool.deleted.add(r.lineNo());

        pool.add(batch);

        // value -> (column_id -> signed count). Rows in sameBatchDeletes contribute
        // -1 in addition to the +1 they got via `batch`, naturally cancelling out.
        Map<String, Map<Integer, Integer>> deltas = new LinkedHashMap<>();
        for (CsvRow r : batch)            contribute(deltas, r, s.columnIds, +1);
        for (CsvRow r : laggedDeletes)    contribute(deltas, r, s.columnIds, -1);
        for (CsvRow r : sameBatchDeletes) contribute(deltas, r, s.columnIds, -1);

        int sent = 0;
        for (Map.Entry<String, Map<Integer, Integer>> e : deltas.entrySet()) {
            Map<Integer, Integer> nonZero = new LinkedHashMap<>();
            for (Map.Entry<Integer, Integer> c : e.getValue().entrySet()) {
                if (c.getValue() != 0) nonZero.put(c.getKey(), c.getValue());
            }
            if (nonZero.isEmpty()) continue;

            LinkEventProto.InvertedIndexDelta msg = LinkEventProto.InvertedIndexDelta.newBuilder()
                    .setValue(e.getKey())
                    .setFileId(s.fileId)
                    .putAllColumnDeltas(nonZero)
                    .build();
            producer.send(new ProducerRecord<>(TOPIC_UCC_IND, e.getKey(), msg.toByteArray()));
            sent++;
        }

        // DONE: emit row-oriented events to TOPIC_FD here once the FD payload shape is finalized.
        for (CsvRow r : batch) emitFdEvents(producer, s, r, false); //inserts
        for (CsvRow r : laggedDeletes) emitFdEvents(producer, s, r, true); //deletes
        for (CsvRow r : sameBatchDeletes) emitFdEvents(producer, s, r, true); //deletes

        producer.flush();
        System.out.printf("  [%10s] batch %4d: %d inserts | %d lagged | %d same-batch -> %d delta msgs%n",
                s.tableName, s.batchNum, batch.size(), laggedDeletes.size(), sameBatchDeletes.size(), sent);
    }

    
    private static void emitFdEvents(
        KafkaProducer<String, byte[]> producer,
        TableStream s,
        CsvRow row,
        boolean isDelete) {

    // 1. Collect all valid (colId -> value) pairs in this row
    Map<Integer, String> rowCols = new LinkedHashMap<>();
    for (Map.Entry<String, String> cell : row.data().entrySet()) {
        Integer colId = s.columnIds.get(cell.getKey());
        if (colId != null) {
            rowCols.put(colId, cell.getValue());
        }
    }

    // 2. For each column, treat it as candidate LHS determiner
    for (Map.Entry<Integer, String> lhs : rowCols.entrySet()) {
        int lhsColId = lhs.getKey();
        String lhsVal = lhs.getValue();

        // 3. RHS contains all other columns in the row
        Map<Integer, String> rhs = new LinkedHashMap<>(rowCols);
        rhs.remove(lhsColId);

        // 4. Kafka Key: "<fileId>:<lhsColId>:<lhsVal>" guarantees all records
        // with the same LHS value route to the same partition
        String kafkaKey = s.fileId + ":" + lhsColId + ":" + lhsVal;

        LinkEventProto.FdRecord msg = LinkEventProto.FdRecord.newBuilder()
                .setFileId(s.fileId)
                .setLhsColumnId(lhsColId)
                .setLhsValue(lhsVal)
                .putAllRhsColumns(rhs)
                .setIsDelete(isDelete)
                .build();

        producer.send(new ProducerRecord<>(TOPIC_FD, kafkaKey, msg.toByteArray()));
    }}

    /** Accumulates `sign` into deltas[value][column_id] for every (col, value) in the row. */
    private static void contribute(
            Map<String, Map<Integer, Integer>> deltas,
            CsvRow row,
            Map<String, Integer> columnIds,
            int sign) {
        for (Map.Entry<String, String> cell : row.data().entrySet()) {
            Integer colId = columnIds.get(cell.getKey());
            if (colId == null) continue;   // shouldn't happen, but be defensive on schema drift
            deltas.computeIfAbsent(cell.getValue(), v -> new LinkedHashMap<>())
                  .merge(colId, sign, Integer::sum);
        }
    }

    // ---------------------------------------------------------------------------
    // Catalog — the id -> name mapping only the producer knows
    // ---------------------------------------------------------------------------

    /** Snapshots every open stream's file name and CSV headers for the master node. */
    private static MasterCatalogProto.CatalogSnapshot buildCatalog(List<TableStream> streams) {
        MasterCatalogProto.CatalogSnapshot.Builder snapshot =
                MasterCatalogProto.CatalogSnapshot.newBuilder().setProducerId(producerId());

        for (TableStream s : streams) {
            MasterCatalogProto.FileMetadata.Builder file = MasterCatalogProto.FileMetadata.newBuilder()
                    .setFileId(s.fileId)
                    .setFileName(s.fileName);

            for (Map.Entry<String, Integer> column : s.columnIds.entrySet()) {
                file.addColumns(MasterCatalogProto.ColumnMetadata.newBuilder()
                        .setColumnId(column.getValue())
                        .setName(column.getKey()));
            }

            snapshot.addFiles(file);
        }

        return snapshot.build();
    }

    private static String producerId() {
        try {
            return "kafka-producer@" + InetAddress.getLocalHost().getHostName();
        } catch (UnknownHostException e) {
            return "kafka-producer";
        }
    }

    // ---------------------------------------------------------------------------
    // Topic creation
    // ---------------------------------------------------------------------------
    private static void ensureTopics() throws Exception {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);

        try (AdminClient admin = AdminClient.create(props)) {
            Set<String> existing = admin.listTopics().names().get();
            List<NewTopic> toCreate = Arrays.stream(TOPICS)
                    .filter(t -> !existing.contains(t))
                    .map(t -> new NewTopic(t, NUM_PARTITIONS, (short) 1))
                    .toList();

            if (!toCreate.isEmpty()) {
                admin.createTopics(toCreate).all().get();
                toCreate.forEach(t -> System.out.printf("Created topic '%s'%n", t.name()));
            }
            Arrays.stream(TOPICS)
                    .filter(existing::contains)
                    .forEach(t -> System.out.printf("Topic '%s' already exists%n", t));
        } catch (ExecutionException e) {
            throw new RuntimeException(e);
        }
    }

    // ---------------------------------------------------------------------------
    // Main
    // ---------------------------------------------------------------------------
    public static void main(String[] args) throws Exception {
        ensureTopics();

        Path dataDir = Paths.get(DATA_DIR);
        if (!Files.isDirectory(dataDir)) {
            System.out.printf("Data directory not found: %s%n", dataDir.toAbsolutePath());
            return;
        }

        List<Path> csvFiles;
        try (var stream = Files.walk(dataDir)) {
            csvFiles = stream
                    .filter(Files::isRegularFile)
                    .filter(p -> p.getFileName().toString().toLowerCase().endsWith(".csv"))
                    .sorted()
                    .toList();
        }

        if (csvFiles.isEmpty()) {
            System.out.printf("No CSV files found under %s%n", dataDir.toAbsolutePath());
            return;
        }

        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,   StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());

        List<TableStream> streams = new ArrayList<>();
        for (int fileId = 0; fileId < csvFiles.size(); fileId++) {
            streams.add(new TableStream(csvFiles.get(fileId), fileId, BATCH_SIZE, SEED));
        }

        // Hand the master the id -> name mapping before any deltas go out, so its
        // very first aggregate log can name files and columns.
        CatalogClient catalogClient = new CatalogClient(MASTER_HOST, MASTER_PORT);
        try {
            catalogClient.register(buildCatalog(streams));
        } finally {
            catalogClient.closeQuietly();
        }

        System.out.printf("%nInterleaving %d table(s) -> %s%n%n", streams.size(), TOPIC_UCC_IND);

        try (KafkaProducer<String, byte[]> producer = new KafkaProducer<>(props)) {
            // Round-robin: pull one batch from each open stream and flush it.
            while (!streams.isEmpty()) {
                for (Iterator<TableStream> it = streams.iterator(); it.hasNext(); ) {
                    TableStream s = it.next();
                    List<CsvRow> batch = s.nextBatch();
                    if (!batch.isEmpty()) {
                        s.batchNum++;
                        flushBatch(producer, s, batch);
                    }
                    if (!s.hasMore()) {
                        s.close();
                        it.remove();
                    }
                }
            }
        } finally {
            for (TableStream s : streams) {
                try { s.close(); } catch (IOException ignore) {}
            }
        }

        System.out.println("\nAll tables replayed.");
    }
}
