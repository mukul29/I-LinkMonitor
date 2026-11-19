package com.linkmonitor.kafka.consumer.handler;

import com.linkmonitor.kafka.consumer.LinkEventProto;
import com.linkmonitor.kafka.consumer.handler.common.*;
import com.linkmonitor.kafka.consumer.store.AttrPair;
import com.linkmonitor.kafka.consumer.store.StateStore;
import com.linkmonitor.kafka.consumer.store.UnreportedChanges;
import com.linkmonitor.kafka.consumer.store.WriteContext;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.Test;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.Assert.assertEquals;

public class CompositeTopicHandlerTest {

    @Test
    public void dispatchesToBothHandlersWithoutParsingInnerHandlers() throws Exception {
        // Build a sample InvertedIndexDelta message
        LinkEventProto.InvertedIndexDelta msg = LinkEventProto.InvertedIndexDelta.newBuilder()
                .setValue("v1")
                .setFileId(7)
                .putColumnDeltas(1, 1)
                .build();
        byte[] raw = msg.toByteArray();

        AtomicInteger uccCount = new AtomicInteger(0);
        AtomicInteger indCount = new AtomicInteger(0);

        TopicHandler<LinkEventProto.InvertedIndexDelta> uccStub = new TopicHandler<>() {
            @Override
            protected LinkEventProto.InvertedIndexDelta parse(byte[] bytes) {
                throw new AssertionError("Inner handler parse should not be called");
            }

            @Override
            protected void handle(ConsumerRecord<String, LinkEventProto.InvertedIndexDelta> record, WriteContext ctx) {
                uccCount.incrementAndGet();
                assertEquals("v1", record.value().getValue());
            }
        };

        TopicHandler<LinkEventProto.InvertedIndexDelta> indStub = new TopicHandler<>() {
            @Override
            protected LinkEventProto.InvertedIndexDelta parse(byte[] bytes) {
                throw new AssertionError("Inner handler parse should not be called");
            }

            @Override
            protected void handle(ConsumerRecord<String, LinkEventProto.InvertedIndexDelta> record, WriteContext ctx) {
                indCount.incrementAndGet();
                assertEquals(7, record.value().getFileId());
            }
        };

        CompositeTopicHandler composite = new CompositeTopicHandler(new TopicHandler[] {uccStub, indStub});

        // Create a minimal WriteContext backed by a temp StateStore so FrequencyProcessor can run.
        Path tmp = Files.createTempDirectory("state-test-");
        StateStore store = new StateStore(tmp.toAbsolutePath().toString());
        Map<Long, Integer> violations = new HashMap<>();
        Map<Long, Integer> distinct = new HashMap<>();
        Map<AttrPair, Integer> intersection = new HashMap<>();
        try (WriteContext ctx = new WriteContext(
                store,
                violations,
                distinct,
                intersection,
                new HashMap<>(),
                new UnreportedChanges())) {
            ConsumerRecord<String, byte[]> rawRecord = new ConsumerRecord<>("debezium.ucc_ind", 0, 5L, "v1", raw);

            composite.dispatch(rawRecord, ctx);

            assertEquals(1, uccCount.get());
            assertEquals(1, indCount.get());
        } finally {
            store.close();
        }
    }
}
