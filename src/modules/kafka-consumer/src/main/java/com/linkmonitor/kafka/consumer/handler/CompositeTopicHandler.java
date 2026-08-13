package com.linkmonitor.kafka.consumer.handler;

import com.linkmonitor.kafka.consumer.LinkEventProto.InvertedIndexDelta;
import com.linkmonitor.kafka.consumer.store.WriteContext;
import org.apache.kafka.clients.consumer.ConsumerRecord;

/**
 * Routes the same parsed payload to multiple TopicHandler instances. Parses bytes once
 * and forwards the typed record to each child handler by delegating to their handle().
 */
public class CompositeTopicHandler extends TopicHandler<InvertedIndexDelta> {

    private final TopicHandler<InvertedIndexDelta>[] children;

    @SafeVarargs
    public CompositeTopicHandler(TopicHandler<InvertedIndexDelta>... children) {
        this.children = children;
    }

    @Override
    protected InvertedIndexDelta parse(byte[] bytes) throws Exception {
        return InvertedIndexDelta.parseFrom(bytes);
    }

    @Override
    protected void handle(ConsumerRecord<String, InvertedIndexDelta> record, WriteContext ctx) {
        for (TopicHandler<InvertedIndexDelta> h : children) {
            h.handle(record, ctx);
        }
    }
}
