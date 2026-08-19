package com.linkmonitor.kafka.consumer.handler;

import com.linkmonitor.kafka.consumer.LinkEventProto;
import com.linkmonitor.kafka.consumer.handler.FrequencyProcessor;
import com.linkmonitor.kafka.consumer.handler.UccHandler;
import com.linkmonitor.kafka.consumer.handler.IndHandler;
import com.linkmonitor.kafka.consumer.handler.CompositeTopicHandler;
import com.linkmonitor.kafka.consumer.handler.UccStateKeys;
import com.linkmonitor.kafka.consumer.store.StateStore;
import com.linkmonitor.kafka.consumer.store.ReadCache;
import com.linkmonitor.kafka.consumer.store.WriteContext;
import org.junit.Test;
import org.rocksdb.RocksDBException;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;

import static org.junit.Assert.assertEquals;

public class FrequencyProcessorIntegrationTest {

    @Test
    public void testFrequencyTransitionsAndUccViolations() throws Exception {
        Path tmp = Files.createTempDirectory("state-");
        String path = tmp.toAbsolutePath().toString();
        StateStore store = new StateStore(path);

        try {
            ReadCache cache = new ReadCache(1000);
            Map<Long, Integer> violations = new HashMap<>();
            Map<com.linkmonitor.kafka.consumer.handler.IndHandler.PairRef, Integer> pairMissing = new HashMap<>();
            WriteContext ctx = new WriteContext(store, cache, violations, pairMissing);

            com.linkmonitor.kafka.consumer.AttributeRegistry registry = com.linkmonitor.kafka.consumer.AttributeRegistry.fromCatalog(com.linkmonitor.kafka.consumer.MasterCatalogProto.CatalogSnapshot.getDefaultInstance());
            CompositeTopicHandler composite = new CompositeTopicHandler(new UccHandler(), new com.linkmonitor.kafka.consumer.handler.IndHandler(registry));

            // 0 -> 1
            LinkEventProto.InvertedIndexDelta msg1 = LinkEventProto.InvertedIndexDelta.newBuilder()
                    .setValue("v")
                    .setFileId(1)
                    .putColumnDeltas(2, 1)
                    .build();
            byte[] raw1 = msg1.toByteArray();

            composite.dispatch(new org.apache.kafka.clients.consumer.ConsumerRecord<>("debezium.ucc_ind", 0, 0L, "v", raw1), ctx);
            ctx.flush();

            byte[] countKey = UccStateKeys.countKey(1, 2, "v");
            assertEquals(1, UccStateKeys.decodeInt(store.get(countKey)));
            byte[] violKey = UccStateKeys.violationKey(1,2);
            assertEquals(0, UccStateKeys.decodeInt(store.get(violKey)));

            // 1 -> 2
            LinkEventProto.InvertedIndexDelta msg2 = LinkEventProto.InvertedIndexDelta.newBuilder()
                    .setValue("v")
                    .setFileId(1)
                    .putColumnDeltas(2, 1)
                    .build();
            byte[] raw2 = msg2.toByteArray();
            composite.dispatch(new org.apache.kafka.clients.consumer.ConsumerRecord<>("debezium.ucc_ind", 0, 1L, "v", raw2), ctx);
            ctx.flush();

            assertEquals(2, UccStateKeys.decodeInt(store.get(countKey)));
            assertEquals(1, UccStateKeys.decodeInt(store.get(violKey)));

            // 2 -> 1
            LinkEventProto.InvertedIndexDelta msg3 = LinkEventProto.InvertedIndexDelta.newBuilder()
                    .setValue("v")
                    .setFileId(1)
                    .putColumnDeltas(2, -1)
                    .build();
            byte[] raw3 = msg3.toByteArray();
            composite.dispatch(new org.apache.kafka.clients.consumer.ConsumerRecord<>("debezium.ucc_ind", 0, 2L, "v", raw3), ctx);
            ctx.flush();

            assertEquals(1, UccStateKeys.decodeInt(store.get(countKey)));
            assertEquals(0, UccStateKeys.decodeInt(store.get(violKey)));

            // 1 -> 0
            LinkEventProto.InvertedIndexDelta msg4 = LinkEventProto.InvertedIndexDelta.newBuilder()
                    .setValue("v")
                    .setFileId(1)
                    .putColumnDeltas(2, -1)
                    .build();
            byte[] raw4 = msg4.toByteArray();
            composite.dispatch(new org.apache.kafka.clients.consumer.ConsumerRecord<>("debezium.ucc_ind", 0, 3L, "v", raw4), ctx);
            ctx.flush();

            assertEquals(0, UccStateKeys.decodeInt(store.get(countKey)));
            assertEquals(0, UccStateKeys.decodeInt(store.get(violKey)));

            store.close();

            // reopen and verify persisted
            StateStore reopened = new StateStore(path);
            assertEquals(0, UccStateKeys.decodeInt(reopened.get(countKey)));
            reopened.close();

        } finally {
            store.close();
        }
    }

    @Test
    public void testMultipleColumnDeltasAndNegativeClamping() throws Exception {
        Path tmp = Files.createTempDirectory("state-");
        String path = tmp.toAbsolutePath().toString();
        StateStore store = new StateStore(path);

        try {
            ReadCache cache = new ReadCache(1000);
            Map<Long, Integer> violations = new HashMap<>();
            Map<com.linkmonitor.kafka.consumer.handler.IndHandler.PairRef, Integer> pairMissing = new HashMap<>();
            WriteContext ctx = new WriteContext(store, cache, violations, pairMissing);

            com.linkmonitor.kafka.consumer.AttributeRegistry registry = com.linkmonitor.kafka.consumer.AttributeRegistry.fromCatalog(com.linkmonitor.kafka.consumer.MasterCatalogProto.CatalogSnapshot.getDefaultInstance());
            CompositeTopicHandler composite = new CompositeTopicHandler(new UccHandler(), new com.linkmonitor.kafka.consumer.handler.IndHandler(registry));

            LinkEventProto.InvertedIndexDelta msg = LinkEventProto.InvertedIndexDelta.newBuilder()
                    .setValue("x")
                    .setFileId(3)
                    .putColumnDeltas(5, 2)
                    .putColumnDeltas(6, -5)
                    .build();
            byte[] raw = msg.toByteArray();

            composite.dispatch(new org.apache.kafka.clients.consumer.ConsumerRecord<>("debezium.ucc_ind", 0, 0L, "x", raw), ctx);
            ctx.flush();

            byte[] key5 = UccStateKeys.countKey(3,5,"x");
            byte[] key6 = UccStateKeys.countKey(3,6,"x");

            assertEquals(2, UccStateKeys.decodeInt(store.get(key5)));
            // negative clamped to 0
            assertEquals(0, UccStateKeys.decodeInt(store.get(key6)));

        } finally {
            store.close();
        }
    }
}
