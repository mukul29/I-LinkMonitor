package com.linkmonitor.kafka.producer;

import com.linkmonitor.kafka.producer.generator.GeneratorFactory;
import com.linkmonitor.kafka.producer.generator.TopicGenerator;
import com.linkmonitor.kafka.producer.model.CsvRow;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.Properties;
import java.util.Set;

import java.util.concurrent.ExecutionException;

public class Producer {

    // ---------------------------------------------------------------------------
    // CONFIG
    // ---------------------------------------------------------------------------

    private static final String BOOTSTRAP_SERVERS =
            "localhost:9092";

    private static final String[] TOPICS = {
            "debezium.inds",
            "debezium.uccs",
            "debezium.fds"
    };

    private static final int NUM_PARTITIONS = 4;

    // Override via:
    // -DdataDir=<path>
    private static final String DATA_DIR =
            System.getProperty(
                    "dataDir",
                    "../../../data/TPCH"
            );

    private static final int BATCH_SIZE = 1_000;

    private static final long SEED = 42L;

    // ---------------------------------------------------------------------------
    // Topic creation
    // ---------------------------------------------------------------------------

    private static void ensureTopics() throws Exception {

        Properties props = new Properties();

        props.put(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG,
                BOOTSTRAP_SERVERS
        );

        try (AdminClient admin = AdminClient.create(props)) {

            Set<String> existing =
                    admin.listTopics().names().get();

            List<NewTopic> toCreate =
                    Arrays.stream(TOPICS)
                            .filter(t -> !existing.contains(t))
                            .map(t ->
                                    new NewTopic(
                                            t,
                                            NUM_PARTITIONS,
                                            (short) 1
                                    )
                            )
                            .toList();

            if (!toCreate.isEmpty()) {

                admin.createTopics(toCreate)
                        .all()
                        .get();

                toCreate.forEach(t ->
                        System.out.printf(
                                "Created topic '%s'%n",
                                t.name()
                        )
                );
            }

            Arrays.stream(TOPICS)
                    .filter(existing::contains)
                    .forEach(t ->
                            System.out.printf(
                                    "Topic '%s' already exists%n",
                                    t
                            )
                    );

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

            System.out.printf(
                    "Data directory not found: %s%n",
                    dataDir.toAbsolutePath()
            );

            return;
        }

        List<Path> csvFiles;

        try (var stream = Files.walk(dataDir)) {

            csvFiles = stream
                    .filter(Files::isRegularFile)
                    .filter(p ->
                            p.getFileName()
                                    .toString()
                                    .toLowerCase()
                                    .endsWith(".csv")
                    )
                    .sorted()
                    .toList();
        }

        if (csvFiles.isEmpty()) {

            System.out.printf(
                    "No CSV files found under %s%n",
                    dataDir.toAbsolutePath()
            );

            return;
        }

        Properties props = new Properties();

        props.put(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG,
                BOOTSTRAP_SERVERS
        );

        props.put(
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,
                StringSerializer.class.getName()
        );

        props.put(
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,
                StringSerializer.class.getName()
        );

        List<TableStream> streams =
                new ArrayList<>();

        for (Path csvPath : csvFiles) {

            streams.add(
                    new TableStream(
                            csvPath,
                            TOPICS,
                            BATCH_SIZE,
                            SEED
                    )
            );
        }

        System.out.printf(
                "%nProcessing %d table(s) → %s%n%n",
                streams.size(),
                Arrays.toString(TOPICS)
        );

        try (KafkaProducer<String, String> producer =
                     new KafkaProducer<>(props)) {

            while (!streams.isEmpty()) {

                for (Iterator<TableStream> it =
                     streams.iterator(); it.hasNext(); ) {

                    TableStream s = it.next();

                    List<CsvRow> batch =
                            s.nextBatch();

                    if (!batch.isEmpty()) {

                        s.batchNum++;

                        for (String topic : TOPICS) {

                            TopicGenerator generator =
                                    GeneratorFactory
                                            .getGenerator(topic);

                            if (generator != null) {

                                generator.publish(
                                        producer,
                                        topic,
                                        s.tableName,
                                        batch
                                );

                            } else {

                                System.out.println(
                                        "No generator found for topic: "
                                                + topic
                                );
                            }
                        }
                    }

                    if (!s.hasMore()) {

                        s.close();

                        it.remove();
                    }
                }
            }

        } finally {

            for (TableStream s : streams) {

                try {

                    s.close();

                } catch (IOException ignore) {
                }
            }
        }

        System.out.println(
                "\nAll tables processed."
        );
    }
}