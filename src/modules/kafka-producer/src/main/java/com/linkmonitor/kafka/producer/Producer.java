package com.linkmonitor.kafka.producer;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import com.linkmonitor.kafka.producer.model.CsvRow;

import com.linkmonitor.kafka.producer.generator.GeneratorFactory;
import com.linkmonitor.kafka.producer.generator.TopicGenerator;

import java.io.IOException;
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

    private static final String[] TOPICS = {"debezium.inds", "debezium.uccs", "debezium.fds"};
    private static final int NUM_PARTITIONS = 4;

    // Override via -DdataDir=<path> when invoking mvn exec:java
    private static final String DATA_DIR =
            System.getProperty("dataDir", "../../../data/TPCH");

    private static final int    BATCH_SIZE       = 1_000;
    private static final double DELETE_RATE      = 0.1;
    private static final int    DELETE_LAG       = 3;
    private static final double SAME_BATCH_FRAC  = 0.2;
    private static final int    POOL_MAX_ROWS    = 500_000;
    private static final long   SEED             = 42L;
    // ---------------------------------------------------------------------------

    private static final ObjectMapper JSON = new ObjectMapper();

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
    // Debezium-format event builders
    // ---------------------------------------------------------------------------
    private static Map<String, Object> insertEvent(String tableName, Map<String, String> row) {
        Map<String, Object> e = new LinkedHashMap<>();
        e.put("op", "c");
        e.put("before", null);
        e.put("after", row);
        e.put("source", Map.of("table", tableName));
        return e;
    }

    private static Map<String, Object> deleteEvent(String tableName, Map<String, String> row) {
        Map<String, Object> e = new LinkedHashMap<>();
        e.put("op", "d");
        e.put("before", row);
        e.put("after", null);
        e.put("source", Map.of("table", tableName));
        return e;
    }

    // ---------------------------------------------------------------------------
    // Batch flush
    // ---------------------------------------------------------------------------
    // TODO: currently the same data is flushed to all the topics. This needs to be updated
    private static void flushBatch(
            KafkaProducer<String, String> producer,
            String topic,
            String tableName,
            List<CsvRow> batch,
            int batchNum,
            DeletePool pool) throws Exception {

        int nDeletes = (int) (batch.size() * DELETE_RATE);
        int nSame    = (int) (nDeletes * SAME_BATCH_FRAC);
        int nLagged  = nDeletes - nSame;

        List<CsvRow> laggedDeletes    = pool.sampleLagged(nLagged);
        List<CsvRow> sameBatchDeletes = pool.sampleCurrent(nSame, batch);

        for (CsvRow r : laggedDeletes)    pool.deleted.add(r.lineNo());
        for (CsvRow r : sameBatchDeletes) pool.deleted.add(r.lineNo());

        pool.add(batch);

        for (CsvRow r : batch) {
            String key = r.data().values().iterator().next();
            producer.send(new ProducerRecord<>(topic, key,
                    JSON.writeValueAsString(insertEvent(tableName, r.data()))));
        }
        for (CsvRow r : laggedDeletes) {
            String key = r.data().values().iterator().next();
            producer.send(new ProducerRecord<>(topic, key,
                    JSON.writeValueAsString(deleteEvent(tableName, r.data()))));
        }
        for (CsvRow r : sameBatchDeletes) {
            String key = r.data().values().iterator().next();
            producer.send(new ProducerRecord<>(topic, key,
                    JSON.writeValueAsString(deleteEvent(tableName, r.data()))));
        }

        producer.flush();
        System.out.printf("  [%10s] batch %4d: %d inserts | %d lagged deletes | %d same-batch deletes%n",
                tableName, batchNum, batch.size(), laggedDeletes.size(), sameBatchDeletes.size());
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
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

        List<TableStream> streams = new ArrayList<>();
        for (Path csvPath : csvFiles) {
            streams.add(new TableStream(csvPath, TOPICS, BATCH_SIZE, SEED));
        }
        System.out.printf("%nInterleaving %d table(s) → %s%n%n", streams.size(), Arrays.toString(TOPICS));

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            // Round-robin: pull one batch from each open stream, fan out to all topics, repeat.
            while (!streams.isEmpty()) {
                for (Iterator<TableStream> it = streams.iterator(); it.hasNext(); ) {
                    TableStream s = it.next();
                    List<CsvRow> batch = s.nextBatch();
                    if (!batch.isEmpty()) {
                        s.batchNum++;
                        for (String topic : TOPICS) {

                            TopicGenerator generator =
                                    GeneratorFactory.getGenerator(topic);

                            if (generator != null) {

                                generator.publish(
                                        producer,
                                        topic,
                                        s.tableName,
                                        batch
                                );

                            } else {

                                System.out.println(
                                        "No generator found for topic: " + topic
                                );
                            }
                        }
                    }
                    // TODO: evaluate whether we should close the file.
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
