package com.linkmonitor.kafka.consumer.handler;

import com.linkmonitor.kafka.consumer.LinkEventProto.InvertedIndexDelta;
import com.linkmonitor.kafka.consumer.store.ReadCache;
import com.linkmonitor.kafka.consumer.store.StateStore;
import com.linkmonitor.kafka.consumer.store.WriteContext;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;

public class IndHandlerTest {

    private Path tmpDir;
    private StateStore store;

    @BeforeEach
    public void setup() throws Exception {
        tmpDir = Files.createTempDirectory("ind-test-");
        store = new StateStore(tmpDir.toString());
    }

    @AfterEach
    public void teardown() {
        store.close();
        try { Files.walk(tmpDir).map(Path::toFile).forEach(f -> f.delete()); } catch (Exception ignore) {}
    }

    @Test
    public void basicValidUnaryInd() throws Exception {
        ReadCache readCache = new ReadCache(1000);
        Map<Long, Integer> violations = UccHandler.loadViolations(store);

        try (WriteContext ctx = new WriteContext(store, readCache, violations)) {
            IndHandler h = new IndHandler();
            // B = {1,2,3}
            InvertedIndexDelta b1 = InvertedIndexDelta.newBuilder().setDatasetId("B").setFileId(0).setValue("1").putColumnDeltas(0,1).build();
            InvertedIndexDelta b2 = InvertedIndexDelta.newBuilder().setDatasetId("B").setFileId(0).setValue("2").putColumnDeltas(0,1).build();
            InvertedIndexDelta b3 = InvertedIndexDelta.newBuilder().setDatasetId("B").setFileId(0).setValue("3").putColumnDeltas(0,1).build();
            h.handle(new ConsumerRecord<>("debezium.ucc_ind",0,0L,"1",b1), ctx);
            h.handle(new ConsumerRecord<>("debezium.ucc_ind",0,1L,"2",b2), ctx);
            h.handle(new ConsumerRecord<>("debezium.ucc_ind",0,2L,"3",b3), ctx);
            // A = {1,2}
            InvertedIndexDelta a1 = InvertedIndexDelta.newBuilder().setDatasetId("A").setFileId(0).setValue("1").putColumnDeltas(0,1).build();
            InvertedIndexDelta a2 = InvertedIndexDelta.newBuilder().setDatasetId("A").setFileId(0).setValue("2").putColumnDeltas(0,1).build();
            h.handle(new ConsumerRecord<>("debezium.ucc_ind",0,3L,"1",a1), ctx);
            h.handle(new ConsumerRecord<>("debezium.ucc_ind",0,4L,"2",a2), ctx);
            ctx.flush();
        }

        byte[] pairAB = IndStateKeys.pairMissingKey("A",0,0,"B",0,0);
        byte[] pairBA = IndStateKeys.pairMissingKey("B",0,0,"A",0,0);
        assertEquals(0, IndStateKeys.decodeInt(store.get(pairAB)));
        assertEquals(1, IndStateKeys.decodeInt(store.get(pairBA)));
    }

    @Test
    public void invalidIndAndDeletion() throws Exception {
        ReadCache readCache = new ReadCache(1000);
        Map<Long, Integer> violations = UccHandler.loadViolations(store);
        IndHandler h = new IndHandler();

        try (WriteContext ctx = new WriteContext(store, readCache, violations)) {
            // B = {1,2,3}
            h.handle(new ConsumerRecord<>("debezium.ucc_ind",0,0L,"1",InvertedIndexDelta.newBuilder().setDatasetId("B").setFileId(0).setValue("1").putColumnDeltas(0,1).build()), ctx);
            h.handle(new ConsumerRecord<>("debezium.ucc_ind",0,1L,"2",InvertedIndexDelta.newBuilder().setDatasetId("B").setFileId(0).setValue("2").putColumnDeltas(0,1).build()), ctx);
            h.handle(new ConsumerRecord<>("debezium.ucc_ind",0,2L,"3",InvertedIndexDelta.newBuilder().setDatasetId("B").setFileId(0).setValue("3").putColumnDeltas(0,1).build()), ctx);
            // A = {1,2,4}
            h.handle(new ConsumerRecord<>("debezium.ucc_ind",0,3L,"1",InvertedIndexDelta.newBuilder().setDatasetId("A").setFileId(0).setValue("1").putColumnDeltas(0,1).build()), ctx);
            h.handle(new ConsumerRecord<>("debezium.ucc_ind",0,4L,"2",InvertedIndexDelta.newBuilder().setDatasetId("A").setFileId(0).setValue("2").putColumnDeltas(0,1).build()), ctx);
            h.handle(new ConsumerRecord<>("debezium.ucc_ind",0,5L,"4",InvertedIndexDelta.newBuilder().setDatasetId("A").setFileId(0).setValue("4").putColumnDeltas(0,1).build()), ctx);
            ctx.flush();
        }

        byte[] pairAB = IndStateKeys.pairMissingKey("A",0,0,"B",0,0);
        assertEquals(1, IndStateKeys.decodeInt(store.get(pairAB)));

        // delete 4 from A -> should decrement missing
        try (WriteContext ctx = new WriteContext(store, readCache, Map.of())) {
            h.handle(new ConsumerRecord<>("debezium.ucc_ind",0,6L,"4",InvertedIndexDelta.newBuilder().setDatasetId("A").setFileId(0).setValue("4").putColumnDeltas(0,-1).build()), ctx);
            ctx.flush();
        }
        assertEquals(0, IndStateKeys.decodeInt(store.get(pairAB)));
    }

    @Test
    public void duplicateValuesAndDirectionality() throws Exception {
        ReadCache readCache = new ReadCache(1000);
        Map<Long, Integer> violations = UccHandler.loadViolations(store);
        IndHandler h = new IndHandler();

        try (WriteContext ctx = new WriteContext(store, readCache, violations)) {
            // B gets value "X" twice
            h.handle(new ConsumerRecord<>("debezium.ucc_ind",0,0L,"X",InvertedIndexDelta.newBuilder().setDatasetId("B").setFileId(0).setValue("X").putColumnDeltas(0,1).build()), ctx);
            h.handle(new ConsumerRecord<>("debezium.ucc_ind",0,1L,"X",InvertedIndexDelta.newBuilder().setDatasetId("B").setFileId(0).setValue("X").putColumnDeltas(0,1).build()), ctx);
            // A gets X once
            h.handle(new ConsumerRecord<>("debezium.ucc_ind",0,2L,"X",InvertedIndexDelta.newBuilder().setDatasetId("A").setFileId(0).setValue("X").putColumnDeltas(0,1).build()), ctx);
            ctx.flush();
        }
        byte[] pairAB = IndStateKeys.pairMissingKey("A",0,0,"B",0,0);
        byte[] pairBA = IndStateKeys.pairMissingKey("B",0,0,"A",0,0);
        // A subset B true
        assertEquals(0, IndStateKeys.decodeInt(store.get(pairAB)));
        // B subset A: duplicates don't change membership, so B's values are subset of A -> missingCount(B,A) == 0
        assertEquals(0, IndStateKeys.decodeInt(store.get(pairBA)));
    }

    @Test
    public void threeAttributesRelations() throws Exception {
        ReadCache readCache = new ReadCache(1000);
        Map<Long, Integer> violations = UccHandler.loadViolations(store);
        IndHandler h = new IndHandler();

        try (WriteContext ctx = new WriteContext(store, readCache, violations)) {
            // A={1,2}
            h.handle(new ConsumerRecord<>("debezium.ucc_ind",0,0L,"1",InvertedIndexDelta.newBuilder().setDatasetId("A").setFileId(0).setValue("1").putColumnDeltas(0,1).build()), ctx);
            h.handle(new ConsumerRecord<>("debezium.ucc_ind",0,1L,"2",InvertedIndexDelta.newBuilder().setDatasetId("A").setFileId(0).setValue("2").putColumnDeltas(0,1).build()), ctx);
            // B={1,2,3}
            h.handle(new ConsumerRecord<>("debezium.ucc_ind",0,2L,"1",InvertedIndexDelta.newBuilder().setDatasetId("B").setFileId(0).setValue("1").putColumnDeltas(0,1).build()), ctx);
            h.handle(new ConsumerRecord<>("debezium.ucc_ind",0,3L,"2",InvertedIndexDelta.newBuilder().setDatasetId("B").setFileId(0).setValue("2").putColumnDeltas(0,1).build()), ctx);
            h.handle(new ConsumerRecord<>("debezium.ucc_ind",0,4L,"3",InvertedIndexDelta.newBuilder().setDatasetId("B").setFileId(0).setValue("3").putColumnDeltas(0,1).build()), ctx);
            // C={1}
            h.handle(new ConsumerRecord<>("debezium.ucc_ind",0,5L,"1",InvertedIndexDelta.newBuilder().setDatasetId("C").setFileId(0).setValue("1").putColumnDeltas(0,1).build()), ctx);
            ctx.flush();
        }

        assertEquals(0, IndStateKeys.decodeInt(store.get(IndStateKeys.pairMissingKey("A",0,0,"B",0,0)))); // A⊆B
        assertEquals(0, IndStateKeys.decodeInt(store.get(IndStateKeys.pairMissingKey("C",0,0,"A",0,0)))); // C⊆A
        assertEquals(0, IndStateKeys.decodeInt(store.get(IndStateKeys.pairMissingKey("C",0,0,"B",0,0)))); // C⊆B
        // reverse directions invalid
        assertEquals(1, IndStateKeys.decodeInt(store.get(IndStateKeys.pairMissingKey("B",0,0,"A",0,0))));
        assertEquals(1, IndStateKeys.decodeInt(store.get(IndStateKeys.pairMissingKey("A",0,0,"C",0,0))));
    }

    @Test
    public void frequencyTransitionMembershipChangesOnlyOn0to1And1to0() throws Exception {
        ReadCache readCache = new ReadCache(1000);
        Map<Long, Integer> violations = UccHandler.loadViolations(store);
        IndHandler h = new IndHandler();

        try (WriteContext ctx = new WriteContext(store, readCache, violations)) {
            // attribute A gets +1, +1, -1, -1 for value V
            InvertedIndexDelta m1 = InvertedIndexDelta.newBuilder().setDatasetId("A").setFileId(0).setValue("V").putColumnDeltas(0,1).build();
            InvertedIndexDelta m2 = InvertedIndexDelta.newBuilder().setDatasetId("A").setFileId(0).setValue("V").putColumnDeltas(0,1).build();
            InvertedIndexDelta m3 = InvertedIndexDelta.newBuilder().setDatasetId("A").setFileId(0).setValue("V").putColumnDeltas(0,-1).build();
            InvertedIndexDelta m4 = InvertedIndexDelta.newBuilder().setDatasetId("A").setFileId(0).setValue("V").putColumnDeltas(0,-1).build();
            h.handle(new ConsumerRecord<>("debezium.ucc_ind",0,0L,"V",m1), ctx); // 0->1 membership change
            h.handle(new ConsumerRecord<>("debezium.ucc_ind",0,1L,"V",m2), ctx); // 1->2 no membership change
            h.handle(new ConsumerRecord<>("debezium.ucc_ind",0,2L,"V",m3), ctx); // 2->1 no membership change
            h.handle(new ConsumerRecord<>("debezium.ucc_ind",0,3L,"V",m4), ctx); // 1->0 membership change
            ctx.flush();
        }

        // After sequence, A no longer has V; ensure freq=0
        assertEquals(0, IndStateKeys.decodeInt(store.get(IndStateKeys.freqKey("A",0,0,"V"))));
    }

    @Test
    public void newAttributeAfterExistingData() throws Exception {
        ReadCache readCache = new ReadCache(1000);
        Map<Long, Integer> violations = UccHandler.loadViolations(store);
        IndHandler h = new IndHandler();

        try (WriteContext ctx = new WriteContext(store, readCache, violations)) {
            // A={1,2,3}
            h.handle(new ConsumerRecord<>("debezium.ucc_ind",0,0L,"1",InvertedIndexDelta.newBuilder().setDatasetId("A").setFileId(0).setValue("1").putColumnDeltas(0,1).build()), ctx);
            h.handle(new ConsumerRecord<>("debezium.ucc_ind",0,1L,"2",InvertedIndexDelta.newBuilder().setDatasetId("A").setFileId(0).setValue("2").putColumnDeltas(0,1).build()), ctx);
            h.handle(new ConsumerRecord<>("debezium.ucc_ind",0,2L,"3",InvertedIndexDelta.newBuilder().setDatasetId("A").setFileId(0).setValue("3").putColumnDeltas(0,1).build()), ctx);
            ctx.flush();
        }

        try (WriteContext ctx = new WriteContext(store, readCache, Map.of())) {
            // Register B={1,2}
            h.handle(new ConsumerRecord<>("debezium.ucc_ind",0,3L,"1",InvertedIndexDelta.newBuilder().setDatasetId("B").setFileId(0).setValue("1").putColumnDeltas(0,1).build()), ctx);
            h.handle(new ConsumerRecord<>("debezium.ucc_ind",0,4L,"2",InvertedIndexDelta.newBuilder().setDatasetId("B").setFileId(0).setValue("2").putColumnDeltas(0,1).build()), ctx);
            ctx.flush();
        }

        // B⊆A true, A⊆B false
        assertEquals(0, IndStateKeys.decodeInt(store.get(IndStateKeys.pairMissingKey("B",0,0,"A",0,0))));
        assertEquals(1, IndStateKeys.decodeInt(store.get(IndStateKeys.pairMissingKey("A",0,0,"B",0,0))));

        try (WriteContext ctx = new WriteContext(store, readCache, Map.of())) {
            // add 3 to B
            h.handle(new ConsumerRecord<>("debezium.ucc_ind",0,5L,"3",InvertedIndexDelta.newBuilder().setDatasetId("B").setFileId(0).setValue("3").putColumnDeltas(0,1).build()), ctx);
            ctx.flush();
        }

        // Now both directions valid
        assertEquals(0, IndStateKeys.decodeInt(store.get(IndStateKeys.pairMissingKey("A",0,0,"B",0,0))));
        assertEquals(0, IndStateKeys.decodeInt(store.get(IndStateKeys.pairMissingKey("B",0,0,"A",0,0))));
    }

    @Test
    public void crossDatasetIdentityAndEmptyAttributeBehavior() throws Exception {
        ReadCache readCache = new ReadCache(1000);
        Map<Long, Integer> violations = UccHandler.loadViolations(store);
        IndHandler h = new IndHandler();

        try (WriteContext ctx = new WriteContext(store, readCache, violations)) {
            // dataset-A attribute A0 = {1}
            h.handle(new ConsumerRecord<>("debezium.ucc_ind",0,0L,"1",InvertedIndexDelta.newBuilder().setDatasetId("dataset-A").setFileId(0).setValue("1").putColumnDeltas(0,1).build()), ctx);
            // dataset-B attribute B0 = {1,2}
            h.handle(new ConsumerRecord<>("debezium.ucc_ind",0,1L,"1",InvertedIndexDelta.newBuilder().setDatasetId("dataset-B").setFileId(0).setValue("1").putColumnDeltas(0,1).build()), ctx);
            h.handle(new ConsumerRecord<>("debezium.ucc_ind",0,2L,"2",InvertedIndexDelta.newBuilder().setDatasetId("dataset-B").setFileId(0).setValue("2").putColumnDeltas(0,1).build()), ctx);
            // Empty attribute E in dataset-C (register then delete)
            h.handle(new ConsumerRecord<>("debezium.ucc_ind",0,3L,"X",InvertedIndexDelta.newBuilder().setDatasetId("C").setFileId(0).setValue("X").putColumnDeltas(0,1).build()), ctx);
            h.handle(new ConsumerRecord<>("debezium.ucc_ind",0,4L,"X",InvertedIndexDelta.newBuilder().setDatasetId("C").setFileId(0).setValue("X").putColumnDeltas(0,-1).build()), ctx);
            ctx.flush();
        }

        // (dataset-A,0,0) subset of (dataset-B,0,0) true
        assertEquals(0, IndStateKeys.decodeInt(store.get(IndStateKeys.pairMissingKey("dataset-A",0,0,"dataset-B",0,0))));
        // empty attribute C: should be subset of all
        assertEquals(0, IndStateKeys.decodeInt(store.get(IndStateKeys.pairMissingKey("C",0,0,"dataset-B",0,0))));
    }

    @Test
    public void multiColumnDeltasAndSentinelValueCollision() throws Exception {
        ReadCache readCache = new ReadCache(1000);
        Map<Long, Integer> violations = UccHandler.loadViolations(store);
        IndHandler h = new IndHandler();

        // First process message with value V for both columns
        try (WriteContext ctx = new WriteContext(store, readCache, violations)) {
            InvertedIndexDelta msg = InvertedIndexDelta.newBuilder().setDatasetId("D").setFileId(0).setValue("V").putColumnDeltas(0,1).putColumnDeltas(1,1).build();
            h.handle(new ConsumerRecord<>("debezium.ucc_ind",0,0L,"V",msg), ctx);
            ctx.flush();
        }

        // Ensure pairMissing between (D,0,0) and (D,0,1) is 0 (both have V)
        assertEquals(0, IndStateKeys.decodeInt(store.get(IndStateKeys.pairMissingKey("D",0,0,"D",0,1))));

        // Now add a value equal to the old sentinel string to attribute (D,0,0) only and ensure it is treated as ordinary value
        try (WriteContext ctx = new WriteContext(store, readCache, violations)) {
            h.handle(new ConsumerRecord<>("debezium.ucc_ind",0,1L,"__IND_ATTR_LIST__",InvertedIndexDelta.newBuilder().setDatasetId("D").setFileId(0).setValue("__IND_ATTR_LIST__").putColumnDeltas(0,1).build()), ctx);
            ctx.flush();
        }

        // Now attr0 has an extra value not in attr1; pairMissing should reflect that
        assertEquals(1, IndStateKeys.decodeInt(store.get(IndStateKeys.pairMissingKey("D",0,0,"D",0,1))));
    }

    @Test
    public void persistenceOfIndStateAcrossStoreReopen() throws Exception {
        ReadCache readCache = new ReadCache(1000);
        Map<Long, Integer> violations = UccHandler.loadViolations(store);
        IndHandler h = new IndHandler();

        try (WriteContext ctx = new WriteContext(store, readCache, violations)) {
            // setup A={1,2}, B={1}
            h.handle(new ConsumerRecord<>("debezium.ucc_ind",0,0L,"1",InvertedIndexDelta.newBuilder().setDatasetId("A").setFileId(0).setValue("1").putColumnDeltas(0,1).build()), ctx);
            h.handle(new ConsumerRecord<>("debezium.ucc_ind",0,1L,"2",InvertedIndexDelta.newBuilder().setDatasetId("A").setFileId(0).setValue("2").putColumnDeltas(0,1).build()), ctx);
            h.handle(new ConsumerRecord<>("debezium.ucc_ind",0,2L,"1",InvertedIndexDelta.newBuilder().setDatasetId("B").setFileId(0).setValue("1").putColumnDeltas(0,1).build()), ctx);
            ctx.flush();
        }

        // read pairMissing before reopen
        int missingBefore = IndStateKeys.decodeInt(store.get(IndStateKeys.pairMissingKey("A",0,0,"B",0,0)));
        store.close();

        // reopen and verify
        StateStore reopened = new StateStore(tmpDir.toString());
        int missingAfter = IndStateKeys.decodeInt(reopened.get(IndStateKeys.pairMissingKey("A",0,0,"B",0,0)));
        reopened.close();
        assertEquals(missingBefore, missingAfter);
    }

}
