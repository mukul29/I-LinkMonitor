package com.linkmonitor.master;

import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.stub.StreamObserver;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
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

    /** Directed source subseteq target reference between two attributes. */
    record IndPairRef(int srcFile, int srcCol, int tgtFile, int tgtCol) implements Comparable<IndPairRef> {
        private static final Comparator<IndPairRef> ORDER =
                Comparator.comparingInt(IndPairRef::srcFile)
                        .thenComparingInt(IndPairRef::srcCol)
                        .thenComparingInt(IndPairRef::tgtFile)
                        .thenComparingInt(IndPairRef::tgtCol);

        @Override
        public int compareTo(IndPairRef other) {
            return ORDER.compare(this, other);
        }
    }

    /**
     * Unordered pair of attributes, keying how many values the two share.
     *
     * Sharing is symmetric, so the two columns are sorted on construction and both directions
     * of a pair land on the same entry — build these only through {@link #of}.
     */
    record SharedPairRef(ColumnRef first, ColumnRef second) {
        static SharedPairRef of(ColumnRef a, ColumnRef b) {
            return a.compareTo(b) <= 0 ? new SharedPairRef(a, b) : new SharedPairRef(b, a);
        }
    }

    private record SummaryPartition(String topic, int partition) {}

    private record FdRef(int fileId, int lhsColumnId, int rhsColumnId)
            implements Comparable<FdRef> {
        @Override
        public int compareTo(FdRef other) {
            int order = Integer.compare(fileId, other.fileId);
            if (order == 0) order = Integer.compare(lhsColumnId, other.lhsColumnId);
            if (order == 0) order = Integer.compare(rhsColumnId, other.rhsColumnId);
            return order;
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
        private volatile int fdPartitionCount;

        void register(MasterMessagesProto.CatalogSnapshot snapshot) {
            fdPartitionCount = snapshot.getFdPartitionCount();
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
            builder.setFdPartitionCount(fdPartitionCount);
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

        int fdPartitionCount() {
            return fdPartitionCount;
        }

        List<ColumnRef> columns() {
            List<ColumnRef> result = new ArrayList<>();
            for (Map.Entry<Integer, FileEntry> file : files.entrySet()) {
                for (Integer columnId : file.getValue().columnNames().keySet()) {
                    result.add(new ColumnRef(file.getKey(), columnId));
                }
            }
            Collections.sort(result);
            return result;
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
        private final Map<SummaryPartition, MasterMessagesProto.AggregatedUccPartitionData> latestByPartition =
                new ConcurrentHashMap<>();
        private final Catalog catalog;

        PartitionSummaryServiceImpl(Catalog catalog) {
            this.catalog = catalog;
        }

        @Override
        public void reportPartitionSummary(
                MasterMessagesProto.AggregatedUccPartitionData request,
                StreamObserver<MasterMessagesProto.Ack> responseObserver) {

            String topic = request.getTopicName().isBlank() ? "unknown" : request.getTopicName();
            latestByPartition.put(new SummaryPartition(topic, request.getPartitionId()), request);
            System.out.println("[master] received summary for " + topic
                    + " partition " + request.getPartitionId());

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

            // Same combine-across-partitions idea, for unary INDs: A subseteq B when the
            // values A holds everywhere are exactly the ones it shares with B.
            logCurrentInds();
            logCurrentFds();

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

        /**
         * Combines the latest snapshot from every partition and reads off the current unary
         * INDs: A subseteq B exactly when A holds no value B lacks, i.e. when every one of A's
         * distinct values is shared with B.
         *
         *   distinct(A) == intersection(A, B)
         *
         * Values are distributed across Kafka partitions by hash of the value string alone
         * (see Producer), independent of file/column, so no partition's counts mean anything
         * on their own. Both quantities sum cleanly though: a value lives in exactly one
         * partition, so summing per-partition counts gives the global one.
         *
         * A pair absent from the intersection totals shares nothing, which is why the lookup
         * below defaults to 0 rather than skipping the pair — the strongest INDs are precisely
         * the ones whose attributes never co-occur with most others, and under a directed
         * "how many are missing" formulation they would go unreported.
         */
        private void logCurrentInds() {
            Map<ColumnRef, Long> distinctTotals = new TreeMap<>();
            Map<SharedPairRef, Long> sharedTotals = new HashMap<>();

            for (MasterMessagesProto.AggregatedUccPartitionData partitionData : latestByPartition.values()) {
                for (MasterMessagesProto.AttrDistinct d : partitionData.getDistinctSnapshotList()) {
                    distinctTotals.merge(new ColumnRef(d.getFileId(), d.getColumnId()),
                            (long) d.getNumber(), Long::sum);
                }
                for (MasterMessagesProto.AttrIntersection i : partitionData.getIntersectionSnapshotList()) {
                    SharedPairRef pair = SharedPairRef.of(
                            new ColumnRef(i.getAFileId(), i.getAColumnId()),
                            new ColumnRef(i.getBFileId(), i.getBColumnId()));
                    sharedTotals.merge(pair, (long) i.getNumber(), Long::sum);
                }
            }

            System.out.println("[master] ==== current INDs (combined across " + latestByPartition.size()
                    + " partition(s)) ===="
                    + (catalog.isEmpty() ? "  [no catalog registered — showing raw ids]" : ""));

            List<IndPairRef> found = new ArrayList<>();
            for (Map.Entry<ColumnRef, Long> source : distinctTotals.entrySet()) {
                long sourceDistinct = source.getValue();
                // An attribute with no values is contained in everything; true, but it says
                // nothing about the data, and it would pair with every other attribute.
                if (sourceDistinct == 0) continue;

                for (ColumnRef target : distinctTotals.keySet()) {
                    if (source.getKey().equals(target)) continue;
                    long shared = sharedTotals.getOrDefault(
                            SharedPairRef.of(source.getKey(), target), 0L);
                    if (shared == sourceDistinct) {
                        found.add(new IndPairRef(source.getKey().fileId(), source.getKey().columnId(),
                                target.fileId(), target.columnId()));
                    }
                }
            }

            Collections.sort(found);
            for (IndPairRef ref : found) {
                System.out.println("[master] IND candidate: "
                        + catalog.label(ref.srcFile(), ref.srcCol())
                        + " subseteq " + catalog.label(ref.tgtFile(), ref.tgtCol()));
            }

            if (found.isEmpty()) {
                System.out.println("[master] no current INDs");
            } else {
                System.out.println("[master] " + found.size() + " IND(s) over "
                        + distinctTotals.size() + " attribute(s)");
            }
        }

        /**
         * Each determinant value is Kafka-keyed to one partition, so that partition can
         * decide whether the value violates an FD. Summing those per-value counters gives
         * the global number of violating determinant values for each directed column pair.
         */
        private void logCurrentFds() {
            int expectedPartitions = catalog.fdPartitionCount();
            long reportedPartitions = latestByPartition.keySet().stream()
                    .filter(p -> "debezium.fds".equals(p.topic()))
                    .map(SummaryPartition::partition)
                    .distinct()
                    .count();

            System.out.println("[master] ==== current FDs (combined across "
                    + reportedPartitions + " FD partition(s)) ====");
            if (expectedPartitions <= 0 || reportedPartitions < expectedPartitions) {
                System.out.println("[master] waiting for FD partition snapshots ("
                        + reportedPartitions + "/" + expectedPartitions + ")");
                return;
            }

            Map<FdRef, Long> violationTotals = new TreeMap<>();
            for (Map.Entry<SummaryPartition, MasterMessagesProto.AggregatedUccPartitionData> entry
                    : latestByPartition.entrySet()) {
                if (!"debezium.fds".equals(entry.getKey().topic())) continue;
                for (MasterMessagesProto.FdViolation violation
                        : entry.getValue().getFdViolationsList()) {
                    FdRef ref = new FdRef(violation.getFileId(),
                            violation.getLhsColumnId(), violation.getRhsColumnId());
                    violationTotals.merge(ref, (long) violation.getViolatingValues(), Long::sum);
                }
            }

            List<ColumnRef> columns = catalog.columns();
            boolean foundValid = false;
            boolean foundViolation = false;
            for (ColumnRef lhs : columns) {
                for (ColumnRef rhs : columns) {
                    if (lhs.fileId() != rhs.fileId() || lhs.equals(rhs)) continue;
                    FdRef ref = new FdRef(lhs.fileId(), lhs.columnId(), rhs.columnId());
                    long violatingValues = violationTotals.getOrDefault(ref, 0L);
                    String dependency = catalog.label(lhs.fileId(), lhs.columnId())
                            + " -> " + catalog.label(rhs.fileId(), rhs.columnId());
                    if (violatingValues == 0) {
                        System.out.println("[master] FD candidate: " + dependency);
                        foundValid = true;
                    } else {
                        System.out.println("[master] FD violated: " + dependency
                                + " (" + violatingValues + " violating LHS value(s))");
                        foundViolation = true;
                    }
                }
            }
            if (!foundValid && !foundViolation) {
                System.out.println("[master] no FD candidates (each file needs at least two columns)");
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