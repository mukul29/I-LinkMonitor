package com.linkmonitor.kafka.consumer.handler.common;

import com.google.protobuf.InvalidProtocolBufferException;
import com.linkmonitor.kafka.consumer.LinkEventProto.InvertedIndexDelta;
import com.linkmonitor.kafka.consumer.store.WriteContext;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.rocksdb.RocksDBException;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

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

    /**
     * Looks up every count the poll's records will update, in one RocksDB call, then gives the
     * parsed records to each handler so it can look up its own state the same way.
     */
    @Override
    public void prepareBatch(List<ConsumerRecord<String, byte[]>> records, WriteContext ctx) {
        List<InvertedIndexDelta> messages = new ArrayList<>(records.size());
        List<byte[]> keys = new ArrayList<>();
        for (ConsumerRecord<String, byte[]> record : records) {
            InvertedIndexDelta msg;
            try {
                msg = InvertedIndexDelta.parseFrom(record.value());
            } catch (InvalidProtocolBufferException e) {
                continue;   // dispatch() reports it when the record is handled
            }
            messages.add(msg);
            for (int columnId : msg.getColumnDeltasMap().keySet()) {
                keys.add(StateKeys.countKey(msg.getFileId(), columnId, msg.getValue()));
            }
        }
        try {
            ctx.frequencies().prefetch(keys);
            for (TopicHandler<InvertedIndexDelta> handler : handlers) {
                handler.prepareMessages(messages, ctx);
            }
        } catch (RocksDBException e) {
            throw new RuntimeException("CompositeTopicHandler: RocksDB prefetch failed", e);
        }
    }

    @Override
    protected void handle(ConsumerRecord<String, InvertedIndexDelta> record, WriteContext ctx) {
        try {
            // Perform shared frequency updates and record transitions for handlers to consume.
            FrequencyProcessor.process(record.value(), ctx);
        } catch (RocksDBException e) {
            throw new RuntimeException("Failed to update shared frequency", e);
        }

        // Forward the same typed record to all handlers. Handlers can be invoked via
        // TopicHandler's protected handle method since CompositeTopicHandler is in common package.
        Arrays.stream(this.handlers).forEach(handler -> handler.handle(record, ctx));
    }
}
