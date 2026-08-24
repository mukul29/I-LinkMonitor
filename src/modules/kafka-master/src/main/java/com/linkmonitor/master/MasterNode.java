package com.linkmonitor.master;

import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.stub.StreamObserver;

import java.io.IOException;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;

import com.google.protobuf.Empty;

public class MasterNode {
    private static final int DEFAULT_PORT = 50051;

    private final Server server;

    public MasterNode(int port) {
        Catalog catalog = new Catalog();
        this.server = ServerBuilder.forPort(port)
                .addService(new PartitionSummaryServiceImpl(catalog))
                .addService(new CatalogServiceImpl(catalog))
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

    /** Identifies one column of one file. Column ids are scoped per file, never global. */
    record ColumnRef(int fileId, int columnId) implements Comparable<ColumnRef> {
        private static final Comparator<ColumnRef> ORDER =
                Comparator.comparingInt(ColumnRef::fileId).thenComparingInt(ColumnRef::columnId);

        @Override
        public int compareTo(ColumnRef other) {
            return ORDER.compare(this, other);
        }
    }

    /**
     * What the integer ids in the stream mean, as registered by the producer over
     * {@link CatalogServiceImpl}. Written once at producer startup, read on every
     * summary log, so a plain concurrent map is enough.
     */
    static final class Catalog {
        private record FileEntry(String fileName, Map<Integer, String> columnNames) {}

        private final Map<Integer, FileEntry> files = new ConcurrentHashMap<>();

        void register(MasterMessagesProto.CatalogSnapshot snapshot) {
            for (MasterMessagesProto.FileMetadata file : snapshot.getFilesList()) {
                Map<Integer, String> columnNames = new LinkedHashMap<>();
                for (MasterMessagesProto.ColumnMetadata column : file.getColumnsList()) {
                    columnNames.put(column.getColumnId(), column.getName());
                }
                files.put(file.getFileId(), new FileEntry(file.getFileName(), columnNames));
            }
        }

        MasterMessagesProto.CatalogSnapshot toSnapshot() {
            MasterMessagesProto.CatalogSnapshot.Builder builder = MasterMessagesProto.CatalogSnapshot.newBuilder();
            builder.setProducerId("");
            for (Map.Entry<Integer, FileEntry> e : files.entrySet()) {
                MasterMessagesProto.FileMetadata.Builder fb = MasterMessagesProto.FileMetadata.newBuilder()
                        .setFileId(e.getKey())
                        .setFileName(e.getValue().fileName());
                for (Map.Entry<Integer, String> col : e.getValue().columnNames().entrySet()) {
                    fb.addColumns(MasterMessagesProto.ColumnMetadata.newBuilder()
                            .setColumnId(col.getKey())
                            .setName(col.getValue())
                            .build());
                }
                builder.addFiles(fb.build());
            }
            return builder.build();
        }

        boolean isEmpty() {
            return files.isEmpty();
        }

        /** Falls back to the raw id when the producer hasn't registered (yet). */
        String fileName(int fileId) {
            FileEntry entry = files.get(fileId);
            return entry == null ? "file#" + fileId : entry.fileName();
        }

        String columnName(int fileId, int columnId) {
            FileEntry entry = files.get(fileId);
            String name = entry == null ? null : entry.columnNames().get(columnId);
            return name == null ? "col#" + columnId : name;
        }

        /** e.g. {@code "XYZ.csv, Age"}. */
        String label(int fileId, int columnId) {
            return fileName(fileId) + ":" + columnName(fileId, columnId);
        }
    }

    static class CatalogServiceImpl extends CatalogServiceGrpc.CatalogServiceImplBase {
        private final Catalog catalog;

        CatalogServiceImpl(Catalog catalog) {
            this.catalog = catalog;
        }

        @Override
        public void registerCatalog(
                MasterMessagesProto.CatalogSnapshot request,
                StreamObserver<MasterMessagesProto.Ack> responseObserver) {

            catalog.register(request);
            System.out.println("[master] catalog registered by " + request.getProducerId()
                    + " — " + request.getFilesCount() + " file(s)");
            for (MasterMessagesProto.FileMetadata file : request.getFilesList()) {
                System.out.println("  file=" + file.getFileId() + " -> " + file.getFileName()
                        + " (" + file.getColumnsCount() + " columns)");
            }

            MasterMessagesProto.Ack ack = MasterMessagesProto.Ack.newBuilder()
                    .setAccepted(true)
                    .setMessage("catalog recorded")
                    .build();

            responseObserver.onNext(ack);
            responseObserver.onCompleted();
        }

        @Override
        public void getCatalog(
                Empty request,
                StreamObserver<MasterMessagesProto.CatalogSnapshot> responseObserver) {
            MasterMessagesProto.CatalogSnapshot snap = catalog.toSnapshot();
            responseObserver.onNext(snap);
            responseObserver.onCompleted();
        }
    }

    static class PartitionSummaryServiceImpl extends PartitionSummaryServiceGrpc.PartitionSummaryServiceImplBase {
        private final Map<Integer, MasterMessagesProto.AggregatedUccPartitionData> latestByPartition =
                new ConcurrentHashMap<>();
        private final Catalog catalog;

        PartitionSummaryServiceImpl(Catalog catalog) {
            this.catalog = catalog;
        }

        @Override
        public void reportPartitionSummary(
                MasterMessagesProto.AggregatedUccPartitionData request,
                StreamObserver<MasterMessagesProto.Ack> responseObserver) {

            latestByPartition.put(request.getPartitionId(), request);
            System.out.println("[master] received summary for partition " + request.getPartitionId());

            for (int i = 0; i < request.getSnapshotCount(); i++) {
                MasterMessagesProto.FileViolationSummary fileSummary = request.getSnapshot(i);
                int fileId = fileSummary.getFileId();
                System.out.println("  file=" + catalog.fileName(fileId));
                for (int j = 0; j < fileSummary.getViolationsCount(); j++) {
                    MasterMessagesProto.ColumnViolation violation = fileSummary.getViolations(j);
                    System.out.println("    column=" + catalog.columnName(fileId, violation.getColumnId())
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
         * counts per (file, column). A column is a valid (current) UCC only if the
         * total violation count across ALL partitions is exactly 0.
         */
        private void logCurrentUccs() {
            Map<ColumnRef, Long> violationTotals = new TreeMap<>();

            for (MasterMessagesProto.AggregatedUccPartitionData partitionData : latestByPartition.values()) {
                for (MasterMessagesProto.FileViolationSummary fileSummary : partitionData.getSnapshotList()) {
                    for (MasterMessagesProto.ColumnViolation violation : fileSummary.getViolationsList()) {
                        ColumnRef ref = new ColumnRef(fileSummary.getFileId(), violation.getColumnId());
                        violationTotals.merge(ref, (long) violation.getNumber(), Long::sum);
                    }
                }
            }

            System.out.println("[master] ==== current UCCs (combined across " + latestByPartition.size()
                    + " partition(s)) ===="
                    + (catalog.isEmpty() ? "  [no catalog registered — showing raw ids]" : ""));

            boolean foundUcc = false;
            for (Map.Entry<ColumnRef, Long> entry : violationTotals.entrySet()) {
                if (entry.getValue() == 0) {
                    ColumnRef ref = entry.getKey();
                    System.out.println("[master] UCC candidate: " + catalog.label(ref.fileId(), ref.columnId()));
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
