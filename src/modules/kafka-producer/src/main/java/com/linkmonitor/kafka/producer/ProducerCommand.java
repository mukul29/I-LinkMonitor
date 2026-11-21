package com.linkmonitor.kafka.producer;

import com.beust.jcommander.JCommander;
import com.beust.jcommander.Parameter;
import com.beust.jcommander.ParameterException;

import java.util.ArrayList;
import java.util.List;

/** Every setting of the producer. Run with {@code --help} to list them. */
public class ProducerCommand {

    @Parameter(names = "--dataDir",
            description = "Workload directory to replay: CSVs with an op column, as made by workload-generator")
    String dataDir = "../../../data/TPCH-workload";

    @Parameter(names = "--dependencies",
            description = "Dependency types to discover, comma-separated. UCC and IND share the "
                    + "debezium.ucc_ind messages; FD alone uses debezium.fds, so an FD-only run sends no UCC/IND data")
    List<DependencyKind> dependencies = new ArrayList<>(List.of(DependencyKind.values()));

    @Parameter(names = "--batchSize",
            description = "Rows per batch. Deltas are additive, so every batch size reaches the same consumer "
                    + "state; larger batches cancel more insert/delete pairs before they reach Kafka")
    int batchSize = 1000;

    @Parameter(names = "--bootstrapServers", description = "Kafka bootstrap servers")
    String bootstrapServers = "localhost:9092";

    @Parameter(names = "--partitions",
            description = "Partitions for each topic the producer creates; existing topics are left as they are")
    int partitions = 6;

    @Parameter(names = "--catalogOnly",
            description = "Register the catalog with the master and exit without sending any data, for a master "
                    + "started while the topics already hold the data. Give the --dataDir, --dependencies and "
                    + "--partitions the data was sent with, so the catalog matches it")
    boolean catalogOnly;

    @Parameter(names = "--masterHost",
            description = "Host of the master's gRPC server, which must accept the catalog before any data is sent")
    String masterHost = "localhost";

    @Parameter(names = "--masterPort", description = "Port of the master's gRPC server")
    int masterPort = 50051;

    @Parameter(names = "--help", help = true, description = "Print this help")
    boolean help;

    /** Parses {@code args}; prints the usage and exits on {@code --help} or a bad argument. */
    static ProducerCommand parse(String[] args) {
        ProducerCommand command = new ProducerCommand();
        JCommander jCommander = JCommander.newBuilder()
                .programName("kafka-producer")
                .addObject(command)
                .build();
        try {
            jCommander.parse(args);
            if (command.dependencies.isEmpty()) {
                throw new ParameterException("--dependencies needs at least one of UCC, IND, FD");
            }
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
