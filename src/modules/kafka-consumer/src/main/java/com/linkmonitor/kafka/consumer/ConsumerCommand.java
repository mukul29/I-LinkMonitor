package com.linkmonitor.kafka.consumer;

import com.beust.jcommander.JCommander;
import com.beust.jcommander.Parameter;
import com.beust.jcommander.ParameterException;

import java.net.InetAddress;
import java.net.UnknownHostException;

/** Every setting of the consumer. Run with {@code --help} to list them. */
public class ConsumerCommand {

    @Parameter(names = "--bootstrapServers", description = "Kafka bootstrap servers")
    String bootstrapServers = "localhost:9092";

    @Parameter(names = "--groupId", description = "Kafka consumer group shared by all workers")
    String groupId = "link-monitor-group";

    @Parameter(names = "--name",
            description = "Name of this consumer, different for every consumer in the group; this machine's "
                    + "hostname if not given. Its workers join the group as <name>-<worker>of<threads>, so the "
                    + "producer's --awaitConsumers can tell consumers apart and see when each has all of its "
                    + "workers in")
    String name;

    @Parameter(names = "--stateDir", description = "Directory for the RocksDB state, one store per topic partition")
    String stateDir = "./state";

    @Parameter(names = "--threads", description = "Worker threads, each with its own Kafka consumer")
    int threads = 2;

    @Parameter(names = "--maxPollRecords",
            description = "Most records one poll hands a worker (Kafka's max.poll.records). Each poll's records are "
                    + "looked up in one RocksDB call and written in one batch, and then committed and reported, so "
                    + "larger polls spread those fixed costs over more records")
    int maxPollRecords = 500;

    @Parameter(names = "--reportInterval",
            description = "Most often, in milliseconds, a partition's state is reported to the master while data "
                    + "keeps arriving; a partition that has caught up is reported at once. Each report holds the "
                    + "partition's full counts, so the ones skipped in between lose nothing")
    int reportInterval = 500;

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
        if (command.name == null) {
            try {
                command.name = InetAddress.getLocalHost().getHostName();
            } catch (UnknownHostException e) {
                System.out.println("Could not find this machine's hostname (" + e.getMessage() + "); pass --name");
                System.exit(1);
            }
        }
        return command;
    }
}
