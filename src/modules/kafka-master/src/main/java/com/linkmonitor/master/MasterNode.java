package com.linkmonitor.master;

import io.grpc.Server;
import io.grpc.ServerBuilder;

import java.io.IOException;

public class MasterNode {
    private static final int DEFAULT_PORT = 50051;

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
        int port = Integer.parseInt(System.getenv().getOrDefault("MASTER_PORT", String.valueOf(DEFAULT_PORT)));
        final MasterNode master = new MasterNode(port);
        master.start();
        master.blockUntilShutdown();
    }
}
