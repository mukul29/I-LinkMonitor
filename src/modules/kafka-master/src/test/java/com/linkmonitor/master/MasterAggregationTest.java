package com.linkmonitor.master;

import com.linkmonitor.master.MasterMessagesProto.Ack;
import com.linkmonitor.master.MasterMessagesProto.AggregatedPartitionData;
import com.linkmonitor.master.MasterMessagesProto.AttrDistinct;
import com.linkmonitor.master.MasterMessagesProto.AttrIntersection;
import com.linkmonitor.master.MasterMessagesProto.CatalogSnapshot;
import com.linkmonitor.master.MasterMessagesProto.ColumnMetadata;
import com.linkmonitor.master.MasterMessagesProto.ColumnViolation;
import com.linkmonitor.master.MasterMessagesProto.DependencyKind;
import com.linkmonitor.master.MasterMessagesProto.DependencyQuery;
import com.linkmonitor.master.MasterMessagesProto.DependencySnapshot;
import com.linkmonitor.master.MasterMessagesProto.FdViolation;
import com.linkmonitor.master.MasterMessagesProto.FileMetadata;
import com.linkmonitor.master.MasterMessagesProto.FileViolationSummary;
import com.linkmonitor.master.MasterMessagesProto.UccDependency;
import io.grpc.stub.StreamObserver;
import org.junit.Test;

import java.util.List;
import java.util.Set;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * The master is the only place the global picture exists: values are spread over partitions by
 * hash of the value alone, so a partition's counts say nothing on their own. These tests feed it
 * partition reports and check which dependencies it considers valid afterwards.
 */
public class MasterAggregationTest {

    private static final StreamObserver<Ack> IGNORE_REPLY = new StreamObserver<>() {
        @Override public void onNext(Ack value) {}
        @Override public void onError(Throwable t) {}
        @Override public void onCompleted() {}
    };

    // One file, t.csv, with two columns A and B.
    private static final int FILE = 1, A_COL = 1, B_COL = 3;

    private static final ColumnRef A = new ColumnRef(FILE, A_COL);
    private static final ColumnRef B = new ColumnRef(FILE, B_COL);
    private static final IndPairRef A_IN_B = new IndPairRef(FILE, A_COL, FILE, B_COL);
    private static final IndPairRef B_IN_A = new IndPairRef(FILE, B_COL, FILE, A_COL);
    private static final FdRef A_TO_B = new FdRef(FILE, A_COL, B_COL);
    private static final FdRef B_TO_A = new FdRef(FILE, B_COL, A_COL);

    /**
     * Builds the service the way MasterNode does, and registers the catalog the way the producer
     * does. No dependency types listed means the run profiles all of them.
     */
    private static PartitionSummaryServiceImpl newService(DependencyKind... profiled) {
        Catalog catalog = new Catalog();
        PartitionSummaryServiceImpl service = PartitionSummaryServiceImpl.create(catalog);
        new CatalogServiceImpl(catalog).registerCatalog(
                CatalogSnapshot.newBuilder()
                        .addFiles(FileMetadata.newBuilder()
                        .setFileId(FILE)
                        .setFileName("t.csv")
                        .addColumns(ColumnMetadata.newBuilder().setColumnId(A_COL).setName("A"))
                        .addColumns(ColumnMetadata.newBuilder().setColumnId(B_COL).setName("B")))
                        .addAllDependencies(List.of(profiled))
                        .build(),
                IGNORE_REPLY);
        return service;
    }

    /** Builds the service and registers the given files, profiling only INDs. */
    private static PartitionSummaryServiceImpl newIndService(FileMetadata.Builder... files) {
        Catalog catalog = new Catalog();
        PartitionSummaryServiceImpl service = PartitionSummaryServiceImpl.create(catalog);
        CatalogSnapshot.Builder snapshot = CatalogSnapshot.newBuilder().addDependencies(DependencyKind.IND);
        for (FileMetadata.Builder file : files) {
            snapshot.addFiles(file);
        }
        new CatalogServiceImpl(catalog).registerCatalog(snapshot.build(), IGNORE_REPLY);
        return service;
    }

    /** A file with columns 0 to columns - 1. */
    private static FileMetadata.Builder file(int fileId, int columns) {
        FileMetadata.Builder file = FileMetadata.newBuilder().setFileId(fileId).setFileName("f" + fileId + ".csv");
        for (int column = 0; column < columns; column++) {
            file.addColumns(ColumnMetadata.newBuilder().setColumnId(column).setName("c" + column));
        }
        return file;
    }

    private static void report(PartitionSummaryServiceImpl service, AggregatedPartitionData.Builder... reports) {
        for (AggregatedPartitionData.Builder r : reports) {
            service.reportPartitionSummary(r.build(), IGNORE_REPLY);
        }
    }

    private static AggregatedPartitionData.Builder partition(int id) {
        return AggregatedPartitionData.newBuilder().setPartitionId(id);
    }

    /** One partition's IND counts: distinct values of A and of B, and how many they share. */
    private static AggregatedPartitionData.Builder indCounts(int id, int distinctA, int distinctB, int shared) {
        return partition(id)
                .addDistinctSnapshot(distinct(A_COL, distinctA))
                .addDistinctSnapshot(distinct(B_COL, distinctB))
                .addIntersectionSnapshot(sharedAB(shared));
    }

    private static AttrDistinct distinct(int column, int count) {
        return AttrDistinct.newBuilder().setFileId(FILE).setColumnId(column).setNumber(count).build();
    }

    private static AttrIntersection sharedAB(int count) {
        return AttrIntersection.newBuilder()
                .setAFileId(FILE).setAColumnId(A_COL)
                .setBFileId(FILE).setBColumnId(B_COL)
                .setNumber(count)
                .build();
    }

    private static FileViolationSummary uccViolations(int column, int count) {
        return FileViolationSummary.newBuilder()
                .setFileId(FILE)
                .addViolations(ColumnViolation.newBuilder().setColumnId(column).setNumber(count))
                .build();
    }

    private static FdViolation fdViolations(int lhs, int rhs, int count) {
        return FdViolation.newBuilder()
                .setFileId(FILE).setLhsColumnId(lhs).setRhsColumnId(rhs).setViolatingValues(count)
                .build();
    }

    /** Before any data, nothing has been violated, so every candidate from the catalog is valid. */
    @Test
    public void catalogSeedsEveryCandidateAsValid() {
        PartitionSummaryServiceImpl service = newService();

        assertEquals(Set.of(A_TO_B, B_TO_A), service.validFds());
        assertEquals(Set.of(A_IN_B, B_IN_A), service.validInds());
        assertEquals(Set.of(A, B), service.validUccs());
    }

    /**
     * Partition 1 alone would say A is contained in B: A holds 2 values there and shares both.
     * But A's third value lives in partition 2, where B has nothing, so A subseteq B fails.
     */
    @Test
    public void partitionLocalInclusionIsNotEnoughOnItsOwn() {
        PartitionSummaryServiceImpl service = newService();

        report(service,
                indCounts(1, /* A */ 2, /* B */ 2, /* shared */ 2),
                indCounts(2, /* A */ 1, /* B */ 0, /* shared */ 0));

        // A: 3 distinct, 2 shared. B: 2 distinct, 2 shared.
        assertEquals(Set.of(B_IN_A), service.validInds());
    }

    @Test
    public void inclusionHoldsOnceEveryPartitionAgrees() {
        PartitionSummaryServiceImpl service = newService();

        report(service,
                indCounts(1, /* A */ 2, /* B */ 2, /* shared */ 2),
                indCounts(2, /* A */ 1, /* B */ 4, /* shared */ 1));

        // A: 3 distinct, all 3 shared. B: 6 distinct, only 3 shared.
        assertEquals(Set.of(A_IN_B), service.validInds());
    }

    /** A pair no partition reported shares nothing, so neither non-empty attribute contains the other. */
    @Test
    public void pairsNeverReportedShareNothing() {
        PartitionSummaryServiceImpl service = newService();

        report(service, partition(1)
                .addDistinctSnapshot(distinct(A_COL, 3))
                .addDistinctSnapshot(distinct(B_COL, 5)));

        assertEquals(Set.of(), service.validInds());
    }

    /**
     * A report may carry only the counts that changed. The master must combine them with what
     * the partition reported before, not treat the missing counts as 0.
     */
    @Test
    public void reportCarryingOnlyChangedKeysIsApplied() {
        PartitionSummaryServiceImpl service = newService();

        // A = {x, y}, B = {x, y}
        report(service, indCounts(0, 2, 2, 2));
        assertEquals(Set.of(A_IN_B, B_IN_A), service.validInds());

        // z enters B only: just distinct(B) changes.
        report(service, partition(0).addDistinctSnapshot(distinct(B_COL, 3)));
        assertEquals(Set.of(A_IN_B), service.validInds());

        // z enters A: distinct(A) and shared change, distinct(B) doesn't.
        report(service, partition(0)
                .addDistinctSnapshot(distinct(A_COL, 3))
                .addIntersectionSnapshot(sharedAB(3)));
        assertEquals(Set.of(A_IN_B, B_IN_A), service.validInds());
    }

    /**
     * After a delete, A's distinct count can drop until it equals what A shares with B, making
     * A subseteq B hold again without any shared count changing.
     */
    @Test
    public void inclusionHoldsAgainWhenOnlyTheSourceShrinks() {
        PartitionSummaryServiceImpl service = newService();

        // A = {x, y}, B = {x}
        report(service, indCounts(0, 2, 1, 1));
        assertEquals(Set.of(B_IN_A), service.validInds());

        // y leaves A: A = {x}. Only distinct(A) changes.
        report(service, partition(0).addDistinctSnapshot(distinct(A_COL, 1)));
        assertEquals(Set.of(A_IN_B, B_IN_A), service.validInds());
    }

    /** A source that loses its last value holds nothing, so it is contained in every column. */
    @Test
    public void anEmptiedSourceIsContainedInEveryColumn() {
        PartitionSummaryServiceImpl service = newService();

        // A = {y}, B = {x}: they share nothing, so neither contains the other.
        report(service, indCounts(0, 1, 1, 0));
        assertEquals(Set.of(), service.validInds());

        // y leaves A. Only distinct(A) changes.
        report(service, partition(0).addDistinctSnapshot(distinct(A_COL, 0)));
        assertEquals(Set.of(A_IN_B), service.validInds());
    }

    @Test
    public void fdViolationsAreSummedAcrossPartitions() {
        PartitionSummaryServiceImpl service = newService();

        report(service,
                partition(0).addFdViolations(fdViolations(A_COL, B_COL, 1)),
                partition(1).addFdViolations(fdViolations(A_COL, B_COL, 2)));
        assertEquals(Set.of(B_TO_A), service.validFds());

        // Partition 1 still reports violations.
        report(service, partition(0).addFdViolations(fdViolations(A_COL, B_COL, 0)));
        assertEquals(Set.of(B_TO_A), service.validFds());

        report(service, partition(1).addFdViolations(fdViolations(A_COL, B_COL, 0)));
        assertEquals(Set.of(A_TO_B, B_TO_A), service.validFds());
    }

    @Test
    public void uccViolationsAreSummedAcrossPartitions() {
        PartitionSummaryServiceImpl service = newService();

        report(service,
                partition(0).addSnapshot(uccViolations(A_COL, 1)),
                partition(1).addSnapshot(uccViolations(A_COL, 1)));
        assertEquals(Set.of(B), service.validUccs());

        // Partition 1 still reports a duplicate.
        report(service, partition(0).addSnapshot(uccViolations(A_COL, 0)));
        assertEquals(Set.of(B), service.validUccs());

        report(service, partition(1).addSnapshot(uccViolations(A_COL, 0)));
        assertEquals(Set.of(A, B), service.validUccs());
    }

    /**
     * A run that profiles only FDs seeds and checks only FDs. Counts for the other types are
     * ignored, even ones that would make a UCC or IND hold if those types were profiled.
     */
    @Test
    public void onlyProfiledDependencyTypesAreSeededAndChecked() {
        PartitionSummaryServiceImpl service = newService(DependencyKind.FD);

        assertEquals(Set.of(A_TO_B, B_TO_A), service.validFds());
        assertEquals(Set.of(), service.validInds());
        assertEquals(Set.of(), service.validUccs());

        report(service,
                indCounts(0, /* A */ 2, /* B */ 2, /* shared */ 2),
                partition(0).addSnapshot(uccViolations(A_COL, 1)),
                partition(0).addSnapshot(uccViolations(A_COL, 0)));
        assertEquals(Set.of(), service.validInds());
        assertEquals(Set.of(), service.validUccs());

        DependencySnapshot snapshot = service.snapshot();
        assertEquals(List.of(DependencyKind.FD), snapshot.getCatalog().getDependenciesList());
        assertEquals(2, snapshot.getCandidates().getFds());
        assertEquals(0, snapshot.getCandidates().getInds());
        assertEquals(0, snapshot.getCandidates().getUccs());
    }

    /** What the frontend reads: the catalog, the valid dependencies, and a version that moves with them. */
    @Test
    public void snapshotListsValidDependenciesAndVersionTracksVerdictChanges() {
        PartitionSummaryServiceImpl service = newService();

        DependencySnapshot seeded = service.snapshot();
        assertEquals("t.csv", seeded.getCatalog().getFiles(0).getFileName());
        assertEquals(2, seeded.getCandidates().getFds());
        assertEquals(2, seeded.getCandidates().getInds());
        assertEquals(2, seeded.getCandidates().getUccs());
        assertEquals(2, seeded.getFdsCount());
        assertEquals(2, seeded.getIndsCount());
        assertEquals(2, seeded.getIndCount());
        assertEquals(2, seeded.getUccsCount());

        report(service, partition(0).addSnapshot(uccViolations(A_COL, 1)));
        DependencySnapshot violated = service.snapshot();
        assertTrue(violated.getVersion() > seeded.getVersion());
        assertEquals(List.of(UccDependency.newBuilder().setFileId(FILE).setColumnId(B_COL).build()),
                violated.getUccsList());

        // The same report again changes no verdict, so the version stays put.
        report(service, partition(0).addSnapshot(uccViolations(A_COL, 1)));
        assertEquals(violated.getVersion(), service.snapshot().getVersion());
    }

    /** A chosen file lists only the INDs whose source or target lies in it; ind_count still counts all. */
    @Test
    public void aChosenFileListsOnlyTheIndsInvolvingIt() {
        // One column in each of files 0, 1 and 2: 6 INDs, 4 of them involving file 0.
        PartitionSummaryServiceImpl service = newIndService(file(0, 1), file(1, 1), file(2, 1));

        DependencySnapshot snapshot = service.snapshot(DependencyQuery.newBuilder().setIndFileId(0).build());
        assertEquals(6, snapshot.getIndCount());
        assertEquals(4, snapshot.getIndsCount());
        assertTrue(snapshot.getIndsList().stream()
                .allMatch(ind -> ind.getSrcFileId() == 0 || ind.getTgtFileId() == 0));
    }

    /** With no file chosen, the INDs are counted but no longer listed once there are too many. */
    @Test
    public void tooManyValidIndsAreCountedButNotListed() {
        // 101 columns: 101 * 100 = 10,100 INDs, all valid before any data.
        PartitionSummaryServiceImpl service = newIndService(file(0, 101));

        DependencySnapshot snapshot = service.snapshot();
        assertTrue(snapshot.getIndCount() > PartitionSummaryServiceImpl.IND_LIST_LIMIT);
        assertEquals(10_100, snapshot.getCandidates().getInds());
        assertEquals(10_100, snapshot.getIndCount());
        assertEquals(0, snapshot.getIndsCount());
    }
}
