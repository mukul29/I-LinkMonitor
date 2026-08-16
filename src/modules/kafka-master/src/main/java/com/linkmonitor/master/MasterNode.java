package com.linkmonitor.master;

import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.stub.StreamObserver;

import java.io.IOException;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;

public class MasterNode {
    private static final int DEFAULT_PORT = 50051;

    private final Server server;

    public MasterNode(int port) {
        this.server = ServerBuilder.forPort(port)
                .addService(new PartitionSummaryServiceImpl())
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
                System.out.println("  file=" + fileSummary.getFileId());
                for (int j = 0; j < fileSummary.getViolationsCount(); j++) {
                    MasterMessagesProto.ColumnViolation violation = fileSummary.getViolations(j);
                    System.out.println("    column=" + violation.getColumnId()
                            + " number=" + violation.getNumber());
                }
            }

            // After recording this partition's snapshot, recombine every partition's
            // latest data to see which columns are currently UCCs (0 violations everywhere).
            logCurrentUccs();

            MasterMessagesProto.Ack ack = MasterMessagesProto.Ack.newBuilder()
                    .setAccepted(true)
                    .setMessage("summary recorded")
                    .build();

            responseObserver.onNext(ack);
            responseObserver.onCompleted();
        }

        /**
         * Combines the latest snapshot data from every partition, summing violation
         * counts per column. A column is a valid (current) UCC only if the total
         * violation count across ALL partitions and ALL files is exactly 0.
         */
        private void logCurrentUccs() {
            Map<Integer, Long> violationTotals = new TreeMap<>();
            Set<Integer> allColumns = new TreeSet<>();

            for (MasterMessagesProto.AggregatedUccPartitionData partitionData : latestByPartition.values()) {
                for (MasterMessagesProto.FileViolationSummary fileSummary : partitionData.getSnapshotList()) {
                    for (MasterMessagesProto.ColumnViolation violation : fileSummary.getViolationsList()) {
                        int column = violation.getColumnId();
                        allColumns.add(column);
                        violationTotals.merge(column, (long) violation.getNumber(), Long::sum);
                    }
                }
            }

            System.out.println("[master] ==== current UCCs (combined across " + latestByPartition.size()
                    + " partition(s)) ====");

            boolean foundUcc = false;
            for (Integer column : allColumns) {
                long totalViolations = violationTotals.getOrDefault(column, 0L);
                if (totalViolations == 0) {
                    System.out.println("[master] UCC: " + column);
                    foundUcc = true;
                }
            }

            if (!foundUcc) {
                System.out.println("[master] no current UCCs");
            }
        }
    }

    public static void main(String[] args) throws IOException, InterruptedException {
        int port = Integer.parseInt(System.getenv().getOrDefault("MASTER_PORT", String.valueOf(DEFAULT_PORT)));
        final MasterNode master = new MasterNode(port);
        master.start();
        master.blockUntilShutdown();
    }
}