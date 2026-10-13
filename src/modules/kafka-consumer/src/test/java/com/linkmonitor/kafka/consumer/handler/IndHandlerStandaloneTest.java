package com.linkmonitor.kafka.consumer.handler;

import com.linkmonitor.kafka.consumer.LinkEventProto;
import com.linkmonitor.kafka.consumer.handler.common.CompositeTopicHandler;
import com.linkmonitor.kafka.consumer.handler.common.TopicHandler;
import com.linkmonitor.kafka.consumer.handler.ind.IndHandler;
import com.linkmonitor.kafka.consumer.store.PairRef;
import com.linkmonitor.kafka.consumer.store.ReadCache;
import com.linkmonitor.kafka.consumer.store.StateStore;
import com.linkmonitor.kafka.consumer.store.WriteContext;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.Test;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;

import static org.junit.Assert.assertEquals;

public class IndHandlerStandaloneTest {

    @Test
    public void testIndHandlerRunsStandaloneWithoutUccHandler() throws Exception {
        Path tmp = Files.createTempDirectory("ind-standalone-test-");
        StateStore store = new StateStore(tmp.toAbsolutePath().toString());
        try {
            ReadCache cache = new ReadCache(1000);
            Map<Long, Integer> violations = new HashMap<>();
            Map<PairRef, Integer> pairMissing = new HashMap<>();
            WriteContext ctx = new WriteContext(store, cache, violations, pairMissing);

            // Configure composite with ONLY IndHandler (no UccHandler!)
            CompositeTopicHandler composite = new CompositeTopicHandler(
                    new TopicHandler[]{ new IndHandler() }
            );

            // Record 1: value "100" in Col 1 and Col 2
            LinkEventProto.InvertedIndexDelta msg1 = LinkEventProto.InvertedIndexDelta.newBuilder()
                    .setValue("100")
                    .setFileId(1)
                    .putColumnDeltas(1, 1)
                    .putColumnDeltas(2, 1)
                    .build();
            composite.dispatch(new ConsumerRecord<>("debezium.ucc_ind", 0, 0L, "100", msg1.toByteArray()), ctx);

            // Record 2: value "200" in Col 1 only
            LinkEventProto.InvertedIndexDelta msg2 = LinkEventProto.InvertedIndexDelta.newBuilder()
                    .setValue("200")
                    .setFileId(1)
                    .putColumnDeltas(1, 1)
                    .build();
            composite.dispatch(new ConsumerRecord<>("debezium.ucc_ind", 0, 1L, "200", msg2.toByteArray()), ctx);
            ctx.flush();

            // Col 1 has "100" and "200". Col 2 has only "100".
            // Pair missing (Col 1 -> Col 2) should be 1 (value "200" in Col 1 is missing in Col 2).
            // Pair missing (Col 2 -> Col 1) should be 0 (all values in Col 2 are present in Col 1).
            PairRef col1ToCol2 = new PairRef(1, 1, 1, 2);
            PairRef col2ToCol1 = new PairRef(1, 2, 1, 1);

            assertEquals(1, (int) pairMissing.getOrDefault(col1ToCol2, 0));
            assertEquals(0, (int) pairMissing.getOrDefault(col2ToCol1, 0));

        } finally {
            store.close();
        }
    }
}
