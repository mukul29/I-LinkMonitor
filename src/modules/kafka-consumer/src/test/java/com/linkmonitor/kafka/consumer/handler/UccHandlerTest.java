package com.linkmonitor.kafka.consumer.handler;

import com.linkmonitor.kafka.consumer.LinkEventProto.InvertedIndexDelta;
import com.linkmonitor.kafka.consumer.store.ReadCache;
import com.linkmonitor.kafka.consumer.store.StateStore;
import com.linkmonitor.kafka.consumer.store.WriteContext;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.rocksdb.RocksDBException;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;

public class UccHandlerTest {

    private Path tmpDir;
    private StateStore store;

    @BeforeEach
    public void setup() throws Exception {
        tmpDir = Files.createTempDirectory("ucc-test-");
        store = new StateStore(tmpDir.toString());
    }

    @AfterEach
    public void teardown() {
        store.close();
        try {
            Files.walk(tmpDir).map(Path::toFile).forEach(f -> f.delete());
        } catch (Exception ignore) {}
    }

    @Test
    public void datasetIdIsIgnoredAndUccBehaviorUnchanged() throws Exception {
        ReadCache readCache = new ReadCache(1000);
        Map<Long, Integer> violations = UccHandler.loadViolations(store);

        // Create context for batch 1
        try (WriteContext ctx = new WriteContext(store, readCache, violations)) {
            InvertedIndexDelta m1 = InvertedIndexDelta.newBuilder()
                    .setDatasetId("dataset-A")
                    .setFileId(0)
                    .setValue("Alice")
                    .putColumnDeltas(0, 1)
                    .build();

            ConsumerRecord<String, InvertedIndexDelta> r1 = new ConsumerRecord<>(
                    "debezium.ucc_ind", 0, 0L, "Alice", m1);

            // call handler directly
            new UccHandler().handle(r1, ctx);
            ctx.flush();
        }

        // After first +1: count = 1, violations = 0
        byte[] countKey = UccStateKeys.countKey(0, 0, "Alice");
        byte[] vKey = UccStateKeys.violationKey(0, 0);
        assertEquals(1, UccStateKeys.decodeInt(store.get(countKey)));
        // violation key may be absent; decodeInt(null) -> 0
        assertEquals(0, UccStateKeys.decodeInt(store.get(vKey)));

        // Second +1 -> count = 2, violations = 1
        try (WriteContext ctx = new WriteContext(store, readCache, violations)) {
            InvertedIndexDelta m2 = InvertedIndexDelta.newBuilder()
                    .setDatasetId("dataset-A")
                    .setFileId(0)
                    .setValue("Alice")
                    .putColumnDeltas(0, 1)
                    .build();
            ConsumerRecord<String, InvertedIndexDelta> r2 = new ConsumerRecord<>(
                    "debezium.ucc_ind", 0, 1L, "Alice", m2);
            new UccHandler().handle(r2, ctx);
            ctx.flush();
        }

        assertEquals(2, UccStateKeys.decodeInt(store.get(countKey)));
        assertEquals(1, UccStateKeys.decodeInt(store.get(vKey)));

        // Then -1 -> count = 1, violations = 0
        try (WriteContext ctx = new WriteContext(store, readCache, violations)) {
            InvertedIndexDelta m3 = InvertedIndexDelta.newBuilder()
                    .setDatasetId("dataset-A")
                    .setFileId(0)
                    .setValue("Alice")
                    .putColumnDeltas(0, -1)
                    .build();
            ConsumerRecord<String, InvertedIndexDelta> r3 = new ConsumerRecord<>(
                    "debezium.ucc_ind", 0, 2L, "Alice", m3);
            new UccHandler().handle(r3, ctx);
            ctx.flush();
        }

        assertEquals(1, UccStateKeys.decodeInt(store.get(countKey)));
        assertEquals(0, UccStateKeys.decodeInt(store.get(vKey)));
    }
}
