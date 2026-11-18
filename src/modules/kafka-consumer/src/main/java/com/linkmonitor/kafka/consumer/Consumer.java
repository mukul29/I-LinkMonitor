package com.linkmonitor.kafka.consumer;

import java.util.ArrayList;
import java.util.List;

public class Consumer {

    // Settings come from the command line; see ConsumerCommand. The topic names are a
    // contract with the producer, so they stay fixed here.
    private static final List<String> TOPICS = List.of("debezium.ucc_ind", "debezium.fds");

    public static void main(String[] args) {
        ConsumerCommand command = ConsumerCommand.parse(args);
        int numThreads = command.threads;

        System.out.printf("Starting %d consumer worker(s) (group=%s, stateDir=%s, master=%s:%d)%n",
                numThreads, command.groupId, command.stateDir, command.masterHost, command.masterPort);

        List<ConsumerWorker> workers = new ArrayList<>(numThreads);
        List<Thread> threads = new ArrayList<>(numThreads);

        for (int i = 0; i < numThreads; i++) {
            ConsumerWorker worker = new ConsumerWorker(i, command.bootstrapServers, command.groupId,
                    command.stateDir, TOPICS, command.masterHost, command.masterPort);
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
}