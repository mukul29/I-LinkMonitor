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

}
