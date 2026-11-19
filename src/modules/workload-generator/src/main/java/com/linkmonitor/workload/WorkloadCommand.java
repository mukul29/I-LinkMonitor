package com.linkmonitor.workload;

import com.beust.jcommander.JCommander;
import com.beust.jcommander.Parameter;
import com.beust.jcommander.ParameterException;

/** Every setting of the workload generator. Run with {@code --help} to list them. */
public class WorkloadCommand {

    @Parameter(names = "--inputDir", description = "Dataset directory; every CSV under it becomes one workload file")
    String inputDir = "../../../data/TPCH";

    @Parameter(names = "--outputDir", description = "Where the workload goes; empty means a sibling of the input named <input>-workload")
    String outputDir = "";

    @Parameter(names = "--hasHeader", arity = 1,
            description = "Whether each input file's first line names its columns. If false, every line is data and "
                    + "the columns are named Attr_1 ... Attr_n, as ddm-akka names them with --fileHasHeader false")
    boolean hasHeader = true;

    @Parameter(names = "--deleteRate", description = "Fraction of inserted rows that get a matching delete later in the stream")
    double deleteRate = 0.1;

    @Parameter(names = "--maxGap", description = "Upper bound on the insert-to-delete distance, in rows")
    int maxGap = 500_000;

    @Parameter(names = "--seed", description = "Random seed; the same seed gives the same workload")
    long seed = 42;

    @Parameter(names = "--help", help = true, description = "Print this help")
    boolean help;

    /** Parses {@code args}; prints the usage and exits on {@code --help} or a bad argument. */
    static WorkloadCommand parse(String[] args) {
        WorkloadCommand command = new WorkloadCommand();
        JCommander jCommander = JCommander.newBuilder()
                .programName("workload-generator")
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
