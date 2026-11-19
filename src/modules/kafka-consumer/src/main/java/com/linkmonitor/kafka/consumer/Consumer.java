package com.linkmonitor.kafka.consumer;

import com.linkmonitor.kafka.consumer.ConsumerCommand.PartitionRange;
import com.linkmonitor.kafka.consumer.MasterCatalogProto.DependencyKind;
import com.linkmonitor.kafka.consumer.handler.common.HandlerFactory;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.common.TopicPartition;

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

    public static void main(String[] args) throws InterruptedException {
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
        // its Kafka consumer.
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
        }));

        threads.forEach(Thread::start);

        for (Thread t : threads) {
            try {
                t.join();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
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