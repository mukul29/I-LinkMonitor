package com.linkmonitor.kafka.consumer;

import com.linkmonitor.kafka.consumer.ConsumerCommand.PartitionRange;
import com.linkmonitor.kafka.consumer.MasterCatalogProto.DependencyKind;
import com.linkmonitor.kafka.consumer.handler.common.HandlerFactory;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.common.TopicPartition;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ExecutionException;

public class Consumer {

    // Settings come from the command line; see ConsumerCommand.

    // Long enough for a worker to finish its batch and close; KafkaConsumer.close() itself
    // waits up to 30 s by default.
    private static final long SHUTDOWN_TIMEOUT_MS = 40_000;

    // How often main checks on the workers.
    private static final long MONITOR_INTERVAL_MS = 500;

    private static final DateTimeFormatter CLOCK =
            DateTimeFormatter.ofPattern("HH:mm:ss.SSS").withZone(ZoneId.systemDefault());

    public static void main(String[] args) throws InterruptedException {
        long startMillis = System.currentTimeMillis();
        ConsumerCommand command = ConsumerCommand.parse(args);

        // The producer chooses which dependency types the run profiles and registers that
        // with the catalog; only the handlers those types need are built.
        Set<DependencyKind> profiled = CatalogClient.awaitProfiledDependencies(command.masterHost, command.masterPort);
        HandlerFactory handlers = new HandlerFactory(profiled);

        // Only topics with a handler are read. A partition that never gets data would
        // otherwise stall its worker: the broker holds a fetch that finds nothing for up to
        // fetch.max.wait.ms, and a consumer sends its next fetch to that broker only after
        // the previous one returns.
        List<String> topics = List.copyOf(handlers.topics());
        List<List<TopicPartition>> assignments = dealPartitions(command, topics);
        int numWorkers = assignments.size();

        // RocksDB creates a store's own directory but not its parents, so stateDir must exist
        // before the workers open their stores in it.
        try {
            Files.createDirectories(Path.of(command.stateDir));
        } catch (IOException e) {
            System.out.printf("Could not create --stateDir %s: %s%n", command.stateDir, e);
            System.exit(1);
        }

        System.out.printf("Starting %d consumer worker(s) for %s on %s, partitions %s (group=%s, stateDir=%s, master=%s:%d)%n",
                numWorkers, profiled, topics,
                command.partitionRange == null ? "all" : command.partitionRange.first() + "-" + command.partitionRange.last(),
                command.groupId, command.stateDir, command.masterHost, command.masterPort);

        List<ConsumerWorker> workers = new ArrayList<>(numWorkers);
        List<Thread> threads = new ArrayList<>(numWorkers);

        for (int i = 0; i < numWorkers; i++) {
            ConsumerWorker worker = new ConsumerWorker(i, command.bootstrapServers, command.groupId,
                    command.stateDir, assignments.get(i), command.masterHost, command.masterPort, handlers,
                    command.maxPollRecords, command.reportInterval, command.rocksdbBackgroundJobs,
                    command.rocksdbStatsInterval);
            workers.add(worker);
            threads.add(new Thread(worker, "consumer-worker-" + i));
        }

        // The JVM exits as soon as this hook returns, so it waits for the workers to finish:
        // each then reports what the master hasn't seen yet and closes its RocksDB stores and
        // its Kafka consumer. Runs on Ctrl+C and on --stopWhenCaughtUp alike.
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            for (ConsumerWorker w : workers) w.requestStop();
            long deadline = System.currentTimeMillis() + SHUTDOWN_TIMEOUT_MS;
            for (Thread t : threads) {
                long remaining = deadline - System.currentTimeMillis();
                if (remaining <= 0) break;
                try {
                    t.join(remaining);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
            printTimes(workers, startMillis);
        }));

        threads.forEach(Thread::start);
        monitor(command, workers, threads, startMillis);
    }

    /**
     * Waits for the workers, logging when the first record arrives. With --stopWhenCaughtUp,
     * exits once records have arrived and every worker has had --caughtUpPolls polls in a row with
     * nothing new and no lag; the exit runs the shutdown hook, as Ctrl+C does.
     */
    private static void monitor(ConsumerCommand command, List<ConsumerWorker> workers, List<Thread> threads,
                                long startMillis) throws InterruptedException {
        boolean firstLogged = false;
        while (threads.stream().anyMatch(Thread::isAlive)) {
            long first = firstRecordMillis(workers);
            if (first > 0 && !firstLogged) {
                System.out.printf("[consumer] first record received at %s, %.1f s after start%n",
                        CLOCK.format(Instant.ofEpochMilli(first)), (first - startMillis) / 1000.0);
                firstLogged = true;
            }
            if (command.stopWhenCaughtUp && first > 0
                    && workers.stream().allMatch(w -> w.caughtUpPolls() >= command.caughtUpPolls)) {
                System.out.printf("[consumer] every worker caught up for %d polls; stopping%n", command.caughtUpPolls);
                System.exit(0);
            }
            Thread.sleep(MONITOR_INTERVAL_MS);
        }
    }

    /**
     * Logs when the first record was received, the last one processed and the consumer exited,
     * and how long consuming took: first record to last, which leaves out waiting for data before
     * and the caught-up polls after, and start to exit.
     */
    private static void printTimes(List<ConsumerWorker> workers, long startMillis) {
        long exit = System.currentTimeMillis();
        long first = firstRecordMillis(workers);
        long last = workers.stream().mapToLong(ConsumerWorker::lastRecordMillis).max().orElse(0);
        if (first == 0) {
            System.out.printf("[consumer] no records received; exit at %s, %.1f s after start%n",
                    CLOCK.format(Instant.ofEpochMilli(exit)), (exit - startMillis) / 1000.0);
            return;
        }
        System.out.printf("[consumer] first record received at %s, last processed at %s, exit at %s%n",
                CLOCK.format(Instant.ofEpochMilli(first)), CLOCK.format(Instant.ofEpochMilli(last)),
                CLOCK.format(Instant.ofEpochMilli(exit)));
        System.out.printf("[consumer] %.1f s from first record to last; %.1f s from start to exit%n",
                (last - first) / 1000.0, (exit - startMillis) / 1000.0);
    }

    /** When the first worker to receive records did, in epoch millis; 0 until one has. */
    private static long firstRecordMillis(List<ConsumerWorker> workers) {
        return workers.stream().mapToLong(ConsumerWorker::firstRecordMillis).filter(t -> t > 0).min().orElse(0);
    }

    /**
     * Deals the partitions this consumer reads, --partitionRange or else all of them, out to at
     * most --threads workers: worker i gets first + i, first + i + threads, ... of every topic,
     * and keeps them for as long as the consumer runs. Exits if the range goes past a topic's
     * partitions.
     */
    private static List<List<TopicPartition>> dealPartitions(ConsumerCommand command, List<String> topics)
            throws InterruptedException {
        Map<String, Integer> counts = partitionCounts(command.bootstrapServers, topics);
        List<List<TopicPartition>> assignments = new ArrayList<>();
        for (String topic : topics) {
            int count = counts.get(topic);
            PartitionRange range = command.partitionRange != null
                    ? command.partitionRange
                    : new PartitionRange(0, count - 1);
            if (range.last() >= count) {
                System.out.printf("--partitionRange %d-%d goes past %s, which has partitions 0-%d%n",
                        range.first(), range.last(), topic, count - 1);
                System.exit(1);
            }
            for (int partition = range.first(); partition <= range.last(); partition++) {
                int worker = (partition - range.first()) % command.threads;
                if (worker == assignments.size()) {
                    assignments.add(new ArrayList<>());
                }
                assignments.get(worker).add(new TopicPartition(topic, partition));
            }
        }
        return assignments;
    }

    /**
     * How many partitions each topic has. The producer creates the topics before it registers
     * the catalog this consumer waited for, so they exist by now.
     */
    private static Map<String, Integer> partitionCounts(String bootstrapServers, List<String> topics)
            throws InterruptedException {
        Properties props = new Properties();
        props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        try (Admin admin = Admin.create(props)) {
            Map<String, Integer> counts = new HashMap<>();
            admin.describeTopics(topics).allTopicNames().get()
                    .forEach((topic, description) -> counts.put(topic, description.partitions().size()));
            return counts;
        } catch (ExecutionException e) {
            throw new IllegalStateException("Could not read the partitions of " + topics + " from Kafka at "
                    + bootstrapServers, e.getCause());
        }
    }
}