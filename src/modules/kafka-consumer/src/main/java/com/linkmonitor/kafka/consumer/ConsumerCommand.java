package com.linkmonitor.kafka.consumer;

import com.beust.jcommander.JCommander;
import com.beust.jcommander.Parameter;
import com.beust.jcommander.ParameterException;

/** Every setting of the consumer. Run with {@code --help} to list them. */
public class ConsumerCommand {

    @Parameter(names = "--bootstrapServers", description = "Kafka bootstrap servers")
    String bootstrapServers = "localhost:9092";

    @Parameter(names = "--groupId", description = "Kafka consumer group shared by all workers")
    String groupId = "link-monitor-group";

    @Parameter(names = "--stateDir", description = "Directory for the RocksDB state, one store per topic partition")
    String stateDir = "./state";

    @Parameter(names = "--threads", description = "Worker threads, each with its own Kafka consumer")
    int threads = 2;

    @Parameter(names = "--rocksdbBackgroundJobs",
            description = "RocksDB flushes and compactions that may run at once (max_background_jobs): a quarter "
                    + "of them, at least 1, are flushes and the rest compactions. Every state store uses this "
                    + "value, and their threads are one pool shared by the whole process: 8 means 2 flush "
                    + "and 6 compaction threads in total")
    int rocksdbBackgroundJobs = 8;

    @Parameter(names = "--rocksdbStatsInterval",
            description = "Print RocksDB statistics for each state store this often, in seconds; 0 turns them off. "
                    + "Collecting them costs a few percent of throughput")
    int rocksdbStatsInterval = 0;

    @Parameter(names = "--masterHost", description = "Host of the master's gRPC server, which receives partition summaries")
    String masterHost = "localhost";

    @Parameter(names = "--masterPort", description = "Port of the master's gRPC server")
    int masterPort = 50051;

    @Parameter(names = "--help", help = true, description = "Print this help")
    boolean help;

    /** Parses {@code args}; prints the usage and exits on {@code --help} or a bad argument. */
    static ConsumerCommand parse(String[] args) {
        ConsumerCommand command = new ConsumerCommand();
        JCommander jCommander = JCommander.newBuilder()
                .programName("kafka-consumer")
                .addObject(command)
                .build();
        try {
            jCommander.parse(args);
        } catch (ParameterException e) {
            System.out.println("Could not parse args: " + e.getMessage());
            jCommander.usage();
            System.exit(1);
        }
        if (command.help) {
            jCommander.usage();
            System.exit(0);
        }
        return command;
    }
}
