package com.linkmonitor.kafka.consumer;

import com.linkmonitor.kafka.consumer.MasterCatalogProto.DependencyKind;
import com.linkmonitor.kafka.consumer.handler.common.HandlerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;

public class Consumer {

    // Settings come from the command line; see ConsumerCommand.

    // Long enough for a worker to finish its batch and close; KafkaConsumer.close() itself
    // waits up to 30 s by default.
    private static final long SHUTDOWN_TIMEOUT_MS = 40_000;

    public static void main(String[] args) throws InterruptedException {
        ConsumerCommand command = ConsumerCommand.parse(args);
        int numThreads = command.threads;

        // The producer chooses which dependency types the run profiles and registers that
        // with the catalog; only the handlers those types need are built.
        Set<DependencyKind> profiled = CatalogClient.awaitProfiledDependencies(command.masterHost, command.masterPort);
        HandlerFactory handlers = new HandlerFactory(profiled);

        // Only topics with a handler are subscribed. A partition that never gets data would
        // otherwise stall its worker: the broker holds a fetch that finds nothing for up to
        // fetch.max.wait.ms, and a consumer sends its next fetch to that broker only after
        // the previous one returns.
        List<String> topics = List.copyOf(handlers.topics());

        System.out.printf("Starting %d consumer worker(s) for %s on %s (name=%s, group=%s, stateDir=%s, master=%s:%d)%n",
                numThreads, profiled, topics, command.name, command.groupId, command.stateDir,
                command.masterHost, command.masterPort);

        List<ConsumerWorker> workers = new ArrayList<>(numThreads);
        List<Thread> threads = new ArrayList<>(numThreads);

        for (int i = 0; i < numThreads; i++) {
            // e.g. steamdeck-2of4: from this the producer's --awaitConsumers learns which consumer
            // a worker belongs to and how many workers that consumer has.
            String clientId = command.name + "-" + i + "of" + numThreads;
            ConsumerWorker worker = new ConsumerWorker(i, clientId, command.bootstrapServers, command.groupId,
                    command.stateDir, topics, command.masterHost, command.masterPort, handlers,
                    command.maxPollRecords, command.reportInterval, command.rocksdbBackgroundJobs,
                    command.rocksdbStatsInterval);
            workers.add(worker);
            threads.add(new Thread(worker, "consumer-worker-" + i));
        }

        // The JVM exits as soon as this hook returns, so it waits for the workers to finish:
        // each then closes its Kafka consumer, which leaves the group right away instead of
        // holding its partitions until the session times out, and closes its RocksDB stores.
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
}