package com.linkmonitor.master;

import com.beust.jcommander.JCommander;
import com.beust.jcommander.Parameter;
import com.beust.jcommander.ParameterException;

/** Every setting of the master node. Run with {@code --help} to list them. */
public class MasterCommand {

    @Parameter(names = "--port", description = "Port the gRPC server listens on")
    int port = 50051;

    @Parameter(names = "--help", help = true, description = "Print this help")
    boolean help;

    /** Parses {@code args}; prints the usage and exits on {@code --help} or a bad argument. */
    static MasterCommand parse(String[] args) {
        MasterCommand command = new MasterCommand();
        JCommander jCommander = JCommander.newBuilder()
                .programName("kafka-master")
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
