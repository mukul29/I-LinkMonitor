package com.linkmonitor.master;

import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.stub.StreamObserver;

import java.io.IOException;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

public class MasterNode {
    private static final int DEFAULT_PORT = 50051;

    private final Server server;

    public MasterNode(int port) {
        this.server = ServerBuilder.forPort(port)
                .addService(new PartitionSummaryServiceImpl())
                .build();
    }

    public static void main(String[] args) throws IOException, InterruptedException {
        int port = Integer.parseInt(System.getenv().getOrDefault("MASTER_PORT", String.valueOf(DEFAULT_PORT)));
        final MasterNode master = new MasterNode(port);
        master.start();
        master.blockUntilShutdown();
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

    static class PartitionSummaryServiceImpl extends PartitionSummaryServiceGrpc.PartitionSummaryServiceImplBase {
        private final Map<Integer, MasterMessagesProto.AggregatedUccPartitionData> latestByPartition =
                new ConcurrentHashMap<>();

        @Override
        public void reportPartitionSummary(
                MasterMessagesProto.AggregatedUccPartitionData request,
                StreamObserver<MasterMessagesProto.Ack> responseObserver) {

            latestByPartition.put(request.getPartitionId(), request);
            System.out.println("[master] received summary for partition " + request.getPartitionId());

            for (int i = 0; i < request.getSnapshotCount(); i++) {
                MasterMessagesProto.FileViolationSummary fileSummary = request.getSnapshot(i);
                System.out.println("  file=" + fileSummary.getFileName());
                for (int j = 0; j < fileSummary.getViolationsCount(); j++) {
                    MasterMessagesProto.ColumnViolation violation = fileSummary.getViolations(j);
                    System.out.println("    column=" + violation.getColumn()
                            + " number=" + violation.getNumber());
                }
            }

            MasterMessagesProto.Ack ack = MasterMessagesProto.Ack.newBuilder()
                    .setAccepted(true)
                    .setMessage("summary recorded")
                    .build();

            responseObserver.onNext(ack);
            responseObserver.onCompleted();
        }
    }
}
