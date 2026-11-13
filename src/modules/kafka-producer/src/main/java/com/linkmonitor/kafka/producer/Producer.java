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
    private static final String[] TOPICS = {TOPIC_UCC_IND, TOPIC_FD};
    private static final int NUM_PARTITIONS = 6;

    // A generated workload (op column + rows), not a raw dataset — see the
    // workload-generator module. Override via -DdataDir=<path>.
    private static final String DATA_DIR =
            System.getProperty("dataDir", "../../../data/TPCH-workload");

    // Master node that resolves file/column ids back to names — override with
    // -DmasterHost/-DmasterPort or MASTER_GRPC_HOST/MASTER_GRPC_PORT.
    private static final String MASTER_HOST = System.getProperty("masterHost",
            System.getenv().getOrDefault("MASTER_GRPC_HOST", "localhost"));
    private static final int MASTER_PORT = Integer.parseInt(System.getProperty("masterPort",
            System.getenv().getOrDefault("MASTER_GRPC_PORT", "50051")));

    // Batching is a pure transport concern: signed deltas are additive, so the
    // consumer reaches the same state under any batch size. Larger batches only
    // absorb more insert/delete pairs before they reach Kafka — sweep it with
    // -DbatchSize to trade message volume against latency and memory.
    private static final int BATCH_SIZE =
            Integer.parseInt(System.getProperty("batchSize", "1000"));

    // ---------------------------------------------------------------------------

    // ---------------------------------------------------------------------------
    // Data types
    // ---------------------------------------------------------------------------
    /** One workload operation: {@code sign} is +1 for an insert, -1 for a delete. */
    record CsvRow(int lineNo, int sign, Map<String, String> data) {}

    /** What one flushed batch contributed, for the end-of-run summary. */
    record BatchStats(int inserts, int deletes, int sent, int suppressed) {}

    // ---------------------------------------------------------------------------
    // Batch flush — aggregate (value, column) signed deltas over the batch's
    // operations, emit one InvertedIndexDelta per distinct value to TOPIC_UCC_IND.
    // ---------------------------------------------------------------------------
    private static BatchStats flushBatch(
            KafkaProducer<String, byte[]> producer,
            TableStream s,
            List<CsvRow> batch) throws Exception {

        // value -> (column_id -> signed count). An insert and its delete landing in
        // the same batch cancel here and never reach Kafka at all — how often that
        // happens is a function of BATCH_SIZE, which is exactly what it measures.
        Map<String, Map<Integer, Integer>> deltas = new LinkedHashMap<>();
        int inserts = 0, deletes = 0;
        for (CsvRow r : batch) {
            if (r.sign() > 0) inserts++; else deletes++;
            contribute(deltas, r, s.columnIds, r.sign());
        }

        int sent = 0, suppressed = 0;
        for (Map.Entry<String, Map<Integer, Integer>> e : deltas.entrySet()) {
            Map<Integer, Integer> nonZero = new LinkedHashMap<>();
            for (Map.Entry<Integer, Integer> c : e.getValue().entrySet()) {
                if (c.getValue() != 0) nonZero.put(c.getKey(), c.getValue());
            }
            if (nonZero.isEmpty()) { suppressed++; continue; }

            LinkEventProto.InvertedIndexDelta msg = LinkEventProto.InvertedIndexDelta.newBuilder()
                    .setValue(e.getKey())
                    .setFileId(s.fileId)
                    .putAllColumnDeltas(nonZero)
                    .build();
            producer.send(new ProducerRecord<>(TOPIC_UCC_IND, e.getKey(), msg.toByteArray()));
            sent++;
        }

        // DONE: emit row-oriented events to TOPIC_FD here once the FD payload shape is finalized.
        for (CsvRow r : batch) sent += emitFdEvents(producer, s, r, (r.sign < 0));

        producer.flush();
        System.out.printf("  [%10s] batch %4d: %d ops (%d i | %d d) -> %d delta msgs (%d cancelled)%n",
                s.tableName, s.batchNum, batch.size(), inserts, deletes, sent, suppressed);
        return new BatchStats(inserts, deletes, sent, suppressed);
    }

    
    private static int emitFdEvents(
        KafkaProducer<String, byte[]> producer,
        TableStream s,
        CsvRow row,
        boolean isDelete) {

        int sent = 0;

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
            sent++;
        }

        return sent;
    }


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
                MasterCatalogProto.CatalogSnapshot.newBuilder()
                        .setProducerId(producerId())
                        .setFdPartitionCount(NUM_PARTITIONS);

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
            int fdPartitions = admin.describeTopics(List.of(TOPIC_FD)).all().get()
                    .get(TOPIC_FD).partitions().size();
            if (fdPartitions != NUM_PARTITIONS) {
                throw new IllegalStateException("Topic '" + TOPIC_FD + "' has " + fdPartitions
                        + " partitions; FD aggregation expects " + NUM_PARTITIONS
                        + ". Recreate the topic or update NUM_PARTITIONS.");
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
            streams.add(new TableStream(csvFiles.get(fileId), fileId, BATCH_SIZE));
        }

        // Hand the master the id -> name mapping before any deltas go out, so its
        // very first aggregate log can name files and columns.
        CatalogClient catalogClient = new CatalogClient(MASTER_HOST, MASTER_PORT);
        try {
            catalogClient.register(buildCatalog(streams));
        } finally {
            catalogClient.closeQuietly();
        }

        System.out.printf("%nInterleaving %d table(s) -> %s (batchSize=%d)%n%n",
                streams.size(), TOPIC_UCC_IND, BATCH_SIZE);

        long inserts = 0, deletes = 0, sent = 0, suppressed = 0;
        long start = System.nanoTime();

        try (KafkaProducer<String, byte[]> producer = new KafkaProducer<>(props)) {
            // Round-robin: pull one batch from each open stream and flush it.
            while (!streams.isEmpty()) {
                for (Iterator<TableStream> it = streams.iterator(); it.hasNext(); ) {
                    TableStream s = it.next();
                    List<CsvRow> batch = s.nextBatch();
                    if (!batch.isEmpty()) {
                        s.batchNum++;
                        BatchStats stats = flushBatch(producer, s, batch);
                        inserts    += stats.inserts();
                        deletes    += stats.deletes();
                        sent       += stats.sent();
                        suppressed += stats.suppressed();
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

        double seconds = (System.nanoTime() - start) / 1e9;
        long ops = inserts + deletes;
        System.out.printf("%n=== replay summary ===%n");
        System.out.printf("  batch size     : %,d%n", BATCH_SIZE);
        System.out.printf("  operations     : %,d  (%,d inserts | %,d deletes)%n", ops, inserts, deletes);
        System.out.printf("  delta messages : %,d%n", sent);
        System.out.printf("  cancelled      : %,d values netted to zero within a batch%n", suppressed);
        System.out.printf("  elapsed        : %.1f s%n", seconds);
        if (seconds > 0) {
            System.out.printf("  throughput     : %,.0f ops/s | %,.0f msgs/s%n", ops / seconds, sent / seconds);
        }
    }
}
