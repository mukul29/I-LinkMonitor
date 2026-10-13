package com.linkmonitor.kafka.consumer.handler.common;

import com.google.protobuf.InvalidProtocolBufferException;
import com.linkmonitor.kafka.consumer.LinkEventProto.InvertedIndexDelta;
import com.linkmonitor.kafka.consumer.store.WriteContext;
import org.apache.kafka.clients.consumer.ConsumerRecord;

import java.util.Arrays;

/**
 * Parses InvertedIndexDelta once and forwards the typed record to multiple handlers.
 */
public class CompositeTopicHandler extends TopicHandler<InvertedIndexDelta> {

    private final TopicHandler<InvertedIndexDelta>[] handlers;

    public CompositeTopicHandler(TopicHandler<InvertedIndexDelta>[] handlers) {
        this.handlers = handlers;
    }

    @Override
    protected InvertedIndexDelta parse(byte[] bytes) throws InvalidProtocolBufferException {
        return InvertedIndexDelta.parseFrom(bytes);
    }

    @Override
    protected void handle(ConsumerRecord<String, InvertedIndexDelta> record, WriteContext ctx) {
        try {
            // Perform shared frequency updates and record transitions for handlers to consume.
            FrequencyProcessor.process(record.value(), ctx);
        } catch (org.rocksdb.RocksDBException e) {
            throw new RuntimeException("Failed to update shared frequency", e);
        }

        // Forward the same typed record to all handlers. Handlers can be invoked via
        // TopicHandler's protected handle method since CompositeTopicHandler is in common package.
        Arrays.stream(this.handlers).forEach(handler -> handler.handle(record, ctx));
    }
}
