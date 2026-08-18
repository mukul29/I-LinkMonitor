package com.linkmonitor.kafka.consumer.handler;

import com.google.protobuf.InvalidProtocolBufferException;
import com.linkmonitor.kafka.consumer.LinkEventProto.InvertedIndexDelta;
import com.linkmonitor.kafka.consumer.store.WriteContext;
import org.apache.kafka.clients.consumer.ConsumerRecord;

/**
 * Parses InvertedIndexDelta once and forwards the typed record to multiple handlers.
 */
public class CompositeTopicHandler extends TopicHandler<InvertedIndexDelta> {

    private final TopicHandler<InvertedIndexDelta> first;
    private final TopicHandler<InvertedIndexDelta> second;

    public CompositeTopicHandler(TopicHandler<InvertedIndexDelta> first,
                                 TopicHandler<InvertedIndexDelta> second) {
        this.first = first;
        this.second = second;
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

        // Forward the same typed record to both handlers. Handlers are in the same package
        // so protected handle() can be invoked directly. They will consume transitions from ctx.
        first.handle(record, ctx);
        second.handle(record, ctx);
    }
}
