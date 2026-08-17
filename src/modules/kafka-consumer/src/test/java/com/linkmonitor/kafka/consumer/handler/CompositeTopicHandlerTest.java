package com.linkmonitor.kafka.consumer.handler;

import com.linkmonitor.kafka.consumer.LinkEventProto;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.Assert.assertEquals;

public class CompositeTopicHandlerTest {

    @Test
    public void dispatchesToBothHandlersWithoutParsingInnerHandlers() {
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
            protected void handle(ConsumerRecord<String, LinkEventProto.InvertedIndexDelta> record, com.linkmonitor.kafka.consumer.store.WriteContext ctx) {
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
            protected void handle(ConsumerRecord<String, LinkEventProto.InvertedIndexDelta> record, com.linkmonitor.kafka.consumer.store.WriteContext ctx) {
                indCount.incrementAndGet();
                assertEquals(7, record.value().getFileId());
            }
        };

        CompositeTopicHandler composite = new CompositeTopicHandler(uccStub, indStub);

        ConsumerRecord<String, byte[]> rawRecord = new ConsumerRecord<>("debezium.ucc_ind", 0, 5L, "v1", raw);

        composite.dispatch(rawRecord, null);

        assertEquals(1, uccCount.get());
        assertEquals(1, indCount.get());
    }
}
