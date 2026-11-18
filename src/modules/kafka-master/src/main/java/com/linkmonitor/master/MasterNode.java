package com.linkmonitor.master;

import io.grpc.Server;
import io.grpc.ServerBuilder;

import java.io.IOException;

public class MasterNode {
    private final Server server;

    public MasterNode(int port) {
        Catalog catalog = new Catalog();
        PartitionSummaryServiceImpl summaryService = PartitionSummaryServiceImpl.create(catalog);
        this.server = ServerBuilder.forPort(port)
                .addService(new CatalogServiceImpl(catalog))
                .addService(summaryService)
                .build();
    }

    private void start() throws IOException {
        server.start();
        System.out.println("[master] gRPC server listening on port " + server.getPort());
    }

    public void stop() {
        if (server != null) {
            server.shutdown();
        }
    }

    public void blockUntilShutdown() throws InterruptedException {
        if (server != null) {
            server.awaitTermination();
        }
    }

    public static void main(String[] args) throws IOException, InterruptedException {
        MasterCommand command = MasterCommand.parse(args);
        final MasterNode master = new MasterNode(command.port);
        master.start();
        master.blockUntilShutdown();
    }
}
