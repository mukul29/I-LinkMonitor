package com.linkmonitor.kafka.consumer.handler;

import com.google.protobuf.InvalidProtocolBufferException;
import com.linkmonitor.kafka.consumer.LinkEventProto.InvertedIndexDelta;
import com.linkmonitor.kafka.consumer.store.WriteContext;
import org.apache.kafka.clients.consumer.ConsumerRecord;

/**
 * Placeholder IND handler. Minimal structure only; no IND logic implemented yet.
 */
public class IndHandler extends TopicHandler<InvertedIndexDelta> {

    @Override
    protected InvertedIndexDelta parse(byte[] bytes) throws InvalidProtocolBufferException {
        return InvertedIndexDelta.parseFrom(bytes);
    }

    @Override
    protected void handle(ConsumerRecord<String, InvertedIndexDelta> record, WriteContext ctx) {
        // Intentionally left blank. IND logic will be implemented here in future.
    }
}
