package com.linkmonitor.kafka.consumer;
import com.linkmonitor.kafka.consumer.handler.HandlerFactory;

import java.util.ArrayList;
import java.util.List;

public class Consumer {

    private static final String DEFAULT_BOOTSTRAP_SERVERS = "localhost:9092";
    private static final String DEFAULT_GROUP_ID = "link-monitor-group";
    private static final String DEFAULT_STATE_DIR = "./state";
    private static final List<String> TOPICS = List.of("debezium.ucc_ind", "debezium.fds");
    private static final int DEFAULT_NUM_THREADS = 2;

    public static void main(String[] args) {
        String bootstrapServers = env("BOOTSTRAP_SERVERS", DEFAULT_BOOTSTRAP_SERVERS);
        String groupId = env("GROUP_ID", DEFAULT_GROUP_ID);
        String stateDir = env("STATE_DIR", DEFAULT_STATE_DIR);
        int numThreads = Integer.parseInt(env("NUM_THREADS", String.valueOf(DEFAULT_NUM_THREADS)));

        System.out.printf("Starting %d consumer worker(s) (group=%s, stateDir=%s)%n",
                numThreads, groupId, stateDir);

        List<ConsumerWorker> workers = new ArrayList<>(numThreads);
        List<Thread> threads = new ArrayList<>(numThreads);

        // Fetch catalog from master and initialize handler factory with registry
        String masterHost = System.getenv().getOrDefault("MASTER_GRPC_HOST", "host.docker.internal");
        int masterPort = Integer.parseInt(System.getenv().getOrDefault("MASTER_GRPC_PORT", "50051"));
        CatalogClient catalogClient = new CatalogClient(masterHost, masterPort);
        AttributeRegistry registry = null;
        try {
            var snap = catalogClient.getCatalog();
            registry = AttributeRegistry.fromCatalog(snap);
        } finally {
            catalogClient.closeQuietly();
        }

        // initialize handlers with registry
        HandlerFactory.init(registry);

        for (int i = 0; i < numThreads; i++) {
            ConsumerWorker worker = new ConsumerWorker(i, bootstrapServers, groupId, stateDir, TOPICS);
            workers.add(worker);
            threads.add(new Thread(worker, "consumer-worker-" + i));
        }

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            for (ConsumerWorker w : workers) w.requestStop();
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

    private static String env(String key, String defaultValue) {
        String val = System.getenv(key);
        return val != null && !val.isBlank() ? val : defaultValue;
    }
}
