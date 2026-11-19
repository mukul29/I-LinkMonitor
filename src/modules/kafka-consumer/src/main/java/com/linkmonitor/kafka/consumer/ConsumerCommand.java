package com.linkmonitor.kafka.consumer;

import com.beust.jcommander.IStringConverter;
import com.beust.jcommander.JCommander;
import com.beust.jcommander.Parameter;
import com.beust.jcommander.ParameterException;

import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** Every setting of the consumer. Run with {@code --help} to list them. */
public class ConsumerCommand {

    @Parameter(names = "--bootstrapServers", description = "Kafka bootstrap servers")
    String bootstrapServers = "localhost:9092";

    @Parameter(names = "--groupId", description = "Kafka consumer group the workers commit their offsets under")
    String groupId = "link-monitor-group";

    @Parameter(names = "--stateDir", description = "Directory for the RocksDB state, one store per topic partition")
    String stateDir = "./state";

    @Parameter(names = "--threads",
            description = "Worker threads, each with its own Kafka consumer; no more start than there are partitions "
                    + "to read")
    int threads = 2;

    @Parameter(names = "--partitionRange", converter = PartitionRange.Converter.class,
            description = "Partitions this consumer reads, as <first>-<last> (e.g. 0-7), of each topic it reads; "
                    + "every partition if not given. Kafka never moves them to another consumer, since a partition's "
                    + "state stays on the machine that read it: with consumers on several machines, give each its "
                    + "own range, together covering every partition")
    PartitionRange partitionRange;

    @Parameter(names = "--stopWhenCaughtUp",
            description = "Stop once every worker has caught up: --caughtUpPolls polls in a row brought it nothing "
                    + "and left none of its partitions with lag. Counting starts with the first record received, "
                    + "so a consumer started before the producer waits for data")
    boolean stopWhenCaughtUp;

    @Parameter(names = "--caughtUpPolls",
            description = "Polls in a row with nothing new and no lag after which --stopWhenCaughtUp counts a worker "
                    + "as caught up. A poll that finds nothing waits up to 500 ms, so 10 is about 5 s")
    int caughtUpPolls = 10;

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
            if (command.caughtUpPolls < 1) {
                throw new ParameterException("--caughtUpPolls must be at least 1");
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

    /** Partitions first to last, both included. */
    public record PartitionRange(int first, int last) {

        /** Reads {@code <first>-<last>}, e.g. {@code 0-7}. */
        public static class Converter implements IStringConverter<PartitionRange> {
            private static final Pattern RANGE = Pattern.compile("(\\d+)-(\\d+)");

            @Override
            public PartitionRange convert(String value) {
                Matcher m = RANGE.matcher(value);
                if (!m.matches() || Integer.parseInt(m.group(1)) > Integer.parseInt(m.group(2))) {
                    throw new ParameterException(
                            "--partitionRange takes <first>-<last> with first <= last, e.g. 0-7, not \"" + value + "\"");
                }
                return new PartitionRange(Integer.parseInt(m.group(1)), Integer.parseInt(m.group(2)));
            }
        }
    }
}
