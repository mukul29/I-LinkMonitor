package com.linkmonitor.master;

import io.grpc.stub.StreamObserver;
import org.junit.Test;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * The master is the only place the global picture exists: values are spread over partitions by
 * hash of the value alone, so a partition's counts say nothing on their own. These tests feed
 * it partition reports that are individually misleading and check it still lands on the right
 * answer, by reading the INDs it actually prints rather than re-deriving them.
 */
public class MasterAggregationTest {

    private static final StreamObserver<MasterMessagesProto.Ack> IGNORE_REPLY =
            new StreamObserver<>() {
                @Override public void onNext(MasterMessagesProto.Ack value) {}
                @Override public void onError(Throwable t) {}
                @Override public void onCompleted() {}
            };

    // Two attributes, named so the assertions below read as inclusion statements.
    private static final int FILE = 1, A_COL = 1, B_COL = 3;

    private static MasterNode.PartitionSummaryServiceImpl serviceWithCatalog() {
        MasterNode.Catalog catalog = new MasterNode.Catalog();
        catalog.register(MasterMessagesProto.CatalogSnapshot.newBuilder()
                .addFiles(MasterMessagesProto.FileMetadata.newBuilder()
                        .setFileId(FILE)
                        .setFileName("t.csv")
                        .addColumns(MasterMessagesProto.ColumnMetadata.newBuilder()
                                .setColumnId(A_COL).setName("A"))
                        .addColumns(MasterMessagesProto.ColumnMetadata.newBuilder()
                                .setColumnId(B_COL).setName("B")))
                .build());
        return new MasterNode.PartitionSummaryServiceImpl(catalog);
    }

    /** One partition's view: how many values A holds locally, and how many it shares with B. */
    private static MasterMessagesProto.AggregatedUccPartitionData partition(
            int id, int distinctA, int distinctB, int shared) {
        return MasterMessagesProto.AggregatedUccPartitionData.newBuilder()
                .setPartitionId(id)
                .addDistinctSnapshot(MasterMessagesProto.AttrDistinct.newBuilder()
                        .setFileId(FILE).setColumnId(A_COL).setNumber(distinctA))
                .addDistinctSnapshot(MasterMessagesProto.AttrDistinct.newBuilder()
                        .setFileId(FILE).setColumnId(B_COL).setNumber(distinctB))
                .addIntersectionSnapshot(MasterMessagesProto.AttrIntersection.newBuilder()
                        .setAFileId(FILE).setAColumnId(A_COL)
                        .setBFileId(FILE).setBColumnId(B_COL).setNumber(shared))
                .build();
    }

    /** Reports every partition, returning the INDs printed after the last one. */
    private static List<String> indsAfterReporting(
            MasterNode.PartitionSummaryServiceImpl svc,
            MasterMessagesProto.AggregatedUccPartitionData... reports) {

        PrintStream realOut = System.out;
        ByteArrayOutputStream captured = new ByteArrayOutputStream();
        try {
            System.setOut(new PrintStream(captured, true, StandardCharsets.UTF_8));
            for (MasterMessagesProto.AggregatedUccPartitionData r : reports) {
                svc.reportPartitionSummary(r, IGNORE_REPLY);
            }
        } finally {
            System.setOut(realOut);
        }

        String out = captured.toString(StandardCharsets.UTF_8);
        // Every report re-prints the whole picture; only the final block is current.
        String last = out.substring(out.lastIndexOf("==== current INDs"));

        List<String> inds = new ArrayList<>();
        for (String line : last.split("\n")) {
            int at = line.indexOf("IND candidate: ");
            if (at >= 0) inds.add(line.substring(at + "IND candidate: ".length()).trim());
        }
        return inds;
    }

    /**
     * A holds 2 values here and shares both with B, so this partition alone would say A is
     * contained in B. It must not be reported until every partition agrees.
     */
    @Test
    public void partitionLocalInclusionIsNotEnoughOnItsOwn() {
        MasterNode.PartitionSummaryServiceImpl svc = serviceWithCatalog();

        List<String> inds = indsAfterReporting(svc,
                partition(1, /* A */ 2, /* B */ 2, /* shared */ 2),
                partition(2, /* A */ 1, /* B */ 0, /* shared */ 0));

        // Globally A holds 3 values but shares only 2 — the third lives in partition 2, where B
        // never appears at all. An attribute absent from a partition must still count against it.
        assertTrue("A subseteq B must not be reported: " + inds,
                inds.stream().noneMatch(s -> s.startsWith("t.csv:A subseteq t.csv:B")));
    }

    /** With every partition's values accounted for, the inclusion does hold. */
    @Test
    public void inclusionIsReportedOnceEveryPartitionAgrees() {
        MasterNode.PartitionSummaryServiceImpl svc = serviceWithCatalog();

        List<String> inds = indsAfterReporting(svc,
                partition(1, /* A */ 2, /* B */ 2, /* shared */ 2),
                partition(2, /* A */ 1, /* B */ 4, /* shared */ 1));

        assertTrue("A subseteq B should be reported: " + inds,
                inds.contains("t.csv:A subseteq t.csv:B"));
        // B holds 6 values and shares 3, so the reverse must not hold.
        assertTrue("B subseteq A must not be reported: " + inds,
                inds.stream().noneMatch(s -> s.startsWith("t.csv:B subseteq t.csv:A")));
    }

    /**
     * A pair no partition ever reported shares nothing, which is a real answer rather than a
     * missing one: an attribute sharing no values is contained in nothing, and an attribute
     * whose every value is shared is contained even though the pair was only ever reported once.
     */
    @Test
    public void pairsNeverReportedAreTreatedAsSharingNothing() {
        MasterNode.PartitionSummaryServiceImpl svc = serviceWithCatalog();

        MasterMessagesProto.AggregatedUccPartitionData onlyDistincts =
                MasterMessagesProto.AggregatedUccPartitionData.newBuilder()
                        .setPartitionId(1)
                        .addDistinctSnapshot(MasterMessagesProto.AttrDistinct.newBuilder()
                                .setFileId(FILE).setColumnId(A_COL).setNumber(3))
                        .addDistinctSnapshot(MasterMessagesProto.AttrDistinct.newBuilder()
                                .setFileId(FILE).setColumnId(B_COL).setNumber(5))
                        .build();

        assertEquals("no intersections reported means no inclusions",
                List.of(), indsAfterReporting(svc, onlyDistincts));
    }

    @Test
    public void fdSnapshotsAreCombinedAndUpdatedInRealtime() {
        MasterNode.Catalog catalog = new MasterNode.Catalog();
        catalog.register(MasterMessagesProto.CatalogSnapshot.newBuilder()
                .addFiles(MasterMessagesProto.FileMetadata.newBuilder()
                        .setFileId(FILE)
                        .setFileName("t.csv")
                        .addColumns(MasterMessagesProto.ColumnMetadata.newBuilder()
                                .setColumnId(A_COL).setName("A"))
                        .addColumns(MasterMessagesProto.ColumnMetadata.newBuilder()
                                .setColumnId(B_COL).setName("B")))
                .build());
        MasterNode.PartitionSummaryServiceImpl svc =
                new MasterNode.PartitionSummaryServiceImpl(catalog);

        String firstReport = fdOutputAfterReporting(svc, fdPartition(0, 1));
        assertTrue("FD violations should be visible before every partition reports",
                firstReport.contains("FD violated: t.csv:A -> t.csv:B (1 violating LHS value(s))"));
        assertTrue("FD candidates should be visible before every partition reports",
                firstReport.contains("FD candidate: t.csv:B -> t.csv:A"));
        assertTrue(firstReport.contains("combined across 1 reported FD partition(s)"));
        assertFalse(firstReport.contains("waiting for FD partition snapshots"));

        List<String> first = fdsAfterReporting(svc, fdPartition(1, 2));
        assertTrue(first.stream().anyMatch(s -> s.startsWith("FD violated: t.csv:A -> t.csv:B")));
        assertTrue(first.stream().anyMatch(s -> s.startsWith("FD candidate: t.csv:B -> t.csv:A")));
        assertTrue(first.stream().anyMatch(s -> s.contains("3 violating LHS value")));

        List<String> afterDelete = fdsAfterReporting(svc,
                fdPartition(0, 0),
                fdPartition(1, 0));
        assertTrue("replacing a partition snapshot must restore the FD",
                afterDelete.stream().anyMatch(s -> s.startsWith("FD candidate: t.csv:A -> t.csv:B")));
    }

    private static MasterMessagesProto.AggregatedUccPartitionData fdPartition(int id, int violations) {
        MasterMessagesProto.AggregatedUccPartitionData.Builder builder =
                MasterMessagesProto.AggregatedUccPartitionData.newBuilder()
                        .setPartitionId(id)
                        .setTopicName("debezium.fds");
        if (violations > 0) {
            builder.addFdViolations(MasterMessagesProto.FdViolation.newBuilder()
                    .setFileId(FILE)
                    .setLhsColumnId(A_COL)
                    .setRhsColumnId(B_COL)
                    .setViolatingValues(violations));
        }
        return builder.build();
    }

    private static List<String> fdsAfterReporting(
            MasterNode.PartitionSummaryServiceImpl svc,
            MasterMessagesProto.AggregatedUccPartitionData... reports) {
        String out = fdOutputAfterReporting(svc, reports);

        String last = out.substring(out.lastIndexOf("==== current FDs"));
        List<String> result = new ArrayList<>();
        for (String line : last.split("\n")) {
            int candidate = line.indexOf("FD candidate: ");
            int violated = line.indexOf("FD violated: ");
            int at = candidate >= 0 ? candidate : violated;
            if (at >= 0) result.add(line.substring(at).trim());
        }
        return result;
    }

    private static String fdOutputAfterReporting(
            MasterNode.PartitionSummaryServiceImpl svc,
            MasterMessagesProto.AggregatedUccPartitionData... reports) {
        PrintStream realOut = System.out;
        ByteArrayOutputStream captured = new ByteArrayOutputStream();
        try {
            System.setOut(new PrintStream(captured, true, StandardCharsets.UTF_8));
            for (MasterMessagesProto.AggregatedUccPartitionData report : reports) {
                svc.reportPartitionSummary(report, IGNORE_REPLY);
            }
        } finally {
            System.setOut(realOut);
        }

        return captured.toString(StandardCharsets.UTF_8);
    }
}
