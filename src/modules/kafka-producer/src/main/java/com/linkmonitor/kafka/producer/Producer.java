package com.linkmonitor.kafka.producer;

import com.linkmonitor.kafka.producer.serialization.InvertedIndexDeltaSerializer;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.ConsumerGroupDescription;
import org.apache.kafka.clients.admin.MemberDescription;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.ConsumerGroupState;
import org.apache.kafka.common.errors.GroupIdNotFoundException;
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
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public class Producer {

    // Settings come from the command line; see ProducerCommand. The topic names are a
    // contract with the consumer, so they stay fixed here.
    private static final String TOPIC_UCC_IND = "debezium.ucc_ind";
    private static final String TOPIC_FD = "debezium.fds";
    private static final String[] TOPICS = {TOPIC_UCC_IND, TOPIC_FD};

    // ---------------------------------------------------------------------------
    // Data types
    // ---------------------------------------------------------------------------
    /** One workload operation: {@code sign} is +1 for an insert, -1 for a delete. */
    record CsvRow(int lineNo, int sign, Map<String, String> data) {}

    /** What one flushed batch contributed, for the end-of-run summary. */
    record BatchStats(int inserts, int deletes, int sent, int suppressed) {}

    // ---------------------------------------------------------------------------
    // Batch flush — sends the batch to the topics the selected dependencies need:
    // one InvertedIndexDelta per distinct value to TOPIC_UCC_IND (UCC, IND), and
    // one FdRecord per row and left-hand column to TOPIC_FD (FD).
    // ---------------------------------------------------------------------------
    private static BatchStats flushBatch(
            KafkaProducer<String, byte[]> producer,
            TableStream s,
            List<CsvRow> batch,
            boolean sendUccInd,
            boolean sendFd) throws Exception {

        int inserts = 0, deletes = 0;
        for (CsvRow r : batch) {
            if (r.sign() > 0) inserts++; else deletes++;
        }

        int sent = 0, suppressed = 0;
        if (sendUccInd) {
            // value -> (column_id -> signed count). An insert and its delete landing in
            // the same batch cancel here and never reach Kafka at all — how often that
            // happens is a function of the batch size, which is exactly what it measures.
            Map<String, Map<Integer, Integer>> deltas = new LinkedHashMap<>();
            for (CsvRow r : batch) {
                contribute(deltas, r, s.columnIds, r.sign());
            }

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
        }

        if (sendFd) {
            for (CsvRow r : batch) sent += emitFdEvents(producer, s, r, (r.sign < 0));
        }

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
    private static MasterCatalogProto.CatalogSnapshot buildCatalog(
            List<TableStream> streams, int partitions, Set<DependencyKind> dependencies) {
        MasterCatalogProto.CatalogSnapshot.Builder snapshot =
                MasterCatalogProto.CatalogSnapshot.newBuilder()
                        .setProducerId(producerId())
                        .setFdPartitionCount(partitions);
        dependencies.forEach(d -> snapshot.addDependencies(d.toProto()));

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
    private static void ensureTopics(String bootstrapServers, int partitions) throws Exception {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);

        try (AdminClient admin = AdminClient.create(props)) {
            Set<String> existing = admin.listTopics().names().get();
            List<NewTopic> toCreate = Arrays.stream(TOPICS)
                    .filter(t -> !existing.contains(t))
                    .map(t -> new NewTopic(t, partitions, (short) 1))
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
    // Waiting for consumers
    // ---------------------------------------------------------------------------
    // How a consumer's worker is listed in the group: <name>-<worker>of<threads>.
    private static final Pattern WORKER_CLIENT_ID = Pattern.compile("(.+)-(\\d+)of(\\d+)");
    private static final long AWAIT_POLL_MS = 500;

    /**
     * Blocks until the group has settled with {@code consumers} consumers, each with all of its
     * workers in, so every partition is where it will stay before any data is sent. A partition's
     * state lives only with the consumer that read it, so a partition that moved to another
     * machine after data started flowing would carry on there without it. Prints who it is still
     * waiting for whenever that changes.
     */
    private static void awaitConsumers(String bootstrapServers, String groupId, int consumers) throws Exception {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);

        try (AdminClient admin = AdminClient.create(props)) {
            String lastStatus = null;
            while (true) {
                ConsumerGroupState state = ConsumerGroupState.DEAD;
                Collection<MemberDescription> members = List.of();
                try {
                    ConsumerGroupDescription group = admin.describeConsumerGroups(List.of(groupId))
                            .describedGroups().get(groupId).get();
                    state = group.state();
                    members = group.members();
                } catch (ExecutionException e) {
                    // Nobody has joined the group yet.
                    if (!(e.getCause() instanceof GroupIdNotFoundException)) throw e;
                }

                // Per consumer name: its workers in the group, and how many workers it has.
                Map<String, Integer> joined = new TreeMap<>();
                Map<String, Integer> threads = new HashMap<>();
                List<String> unnamed = new ArrayList<>();
                for (MemberDescription member : members) {
                    Matcher m = WORKER_CLIENT_ID.matcher(member.clientId());
                    if (m.matches()) {
                        joined.merge(m.group(1), 1, Integer::sum);
                        threads.put(m.group(1), Integer.parseInt(m.group(3)));
                    } else {
                        unnamed.add(member.clientId());
                    }
                }

                List<String> parts = new ArrayList<>();
                joined.forEach((name, count) -> parts.add(name + " " + count + "/" + threads.get(name)
                        + (count > threads.get(name) ? " (more workers than it has: is its --name shared?)" : "")));
                if (!unnamed.isEmpty()) {
                    parts.add("workers without a consumer name " + unnamed);
                }
                String consumersIn = parts.isEmpty() ? "none yet" : String.join(", ", parts);

                boolean allIn = joined.size() == consumers
                        && unnamed.isEmpty()
                        && joined.entrySet().stream().allMatch(e -> e.getValue().equals(threads.get(e.getKey())));
                if (allIn && state == ConsumerGroupState.STABLE) {
                    System.out.printf("[producer] all %d consumer(s) in group %s: %s; sending%n",
                            consumers, groupId, consumersIn);
                    return;
                }

                String status = String.format("[producer] waiting for %d consumer(s) in group %s (%s): %s",
                        consumers, groupId, state, consumersIn);
                if (!status.equals(lastStatus)) {
                    System.out.println(status);
                    lastStatus = status;
                }
                Thread.sleep(AWAIT_POLL_MS);
            }
        }
    }

    // ---------------------------------------------------------------------------
    // Main
    // ---------------------------------------------------------------------------
    public static void main(String[] args) throws Exception {
        ProducerCommand command = ProducerCommand.parse(args);
        Set<DependencyKind> dependencies = EnumSet.copyOf(command.dependencies);
        boolean sendUccInd = dependencies.contains(DependencyKind.UCC) || dependencies.contains(DependencyKind.IND);
        boolean sendFd = dependencies.contains(DependencyKind.FD);
        ensureTopics(command.bootstrapServers, command.partitions);

        Path dataDir = Paths.get(command.dataDir);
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
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, command.bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,   StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());

        List<TableStream> streams = new ArrayList<>();
        for (int fileId = 0; fileId < csvFiles.size(); fileId++) {
            streams.add(new TableStream(csvFiles.get(fileId), fileId, command.batchSize));
        }

        // The master builds its candidate dependencies from the catalog, so it must have
        // it before any deltas go out.
        CatalogClient catalogClient = new CatalogClient(command.masterHost, command.masterPort);
        boolean registered;
        try {
            registered = catalogClient.register(buildCatalog(streams, command.partitions, dependencies));
        } finally {
            catalogClient.closeQuietly();
        }
        if (!registered) {
            System.err.println("[producer] master did not accept the catalog; not sending data");
            for (TableStream s : streams) {
                try { s.close(); } catch (IOException ignore) {}
            }
            return;
        }

        // Consumers join the group only once the master has the catalog, so this comes after
        // registering it.
        if (command.awaitConsumers > 0) {
            awaitConsumers(command.bootstrapServers, command.groupId, command.awaitConsumers);
        }

        List<String> topics = new ArrayList<>();
        if (sendUccInd) topics.add(TOPIC_UCC_IND);
        if (sendFd) topics.add(TOPIC_FD);
        System.out.printf("%nInterleaving %d table(s) for %s -> %s (batchSize=%d)%n%n",
                streams.size(), dependencies, String.join(", ", topics), command.batchSize);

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
                        BatchStats stats = flushBatch(producer, s, batch, sendUccInd, sendFd);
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
        System.out.printf("  batch size     : %,d%n", command.batchSize);
        System.out.printf("  operations     : %,d  (%,d inserts | %,d deletes)%n", ops, inserts, deletes);
        System.out.printf("  delta messages : %,d%n", sent);
        System.out.printf("  cancelled      : %,d values netted to zero within a batch%n", suppressed);
        System.out.printf("  elapsed        : %.1f s%n", seconds);
        if (seconds > 0) {
            System.out.printf("  throughput     : %,.0f ops/s | %,.0f msgs/s%n", ops / seconds, sent / seconds);
        }
    }
}
