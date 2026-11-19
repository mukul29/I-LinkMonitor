package com.linkmonitor.kafka.consumer.handler.common;

import com.linkmonitor.kafka.consumer.store.WriteContext;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.rocksdb.RocksDBException;

import java.util.List;

/**
 * One handler per topic. Each implementation owns its own {@code byte[] -> T} parser,
 * so the consumer can stay a single {@code KafkaConsumer<String, byte[]>} while
 * different topics carry different payload types.
 */
public abstract class TopicHandler<T> {

    /** Decode the raw Kafka value bytes into this handler's typed payload. */
    protected abstract T parse(byte[] bytes) throws Exception;

    /** Act on the parsed record; stage any state mutations into {@code ctx}. */
    protected abstract void handle(ConsumerRecord<String, T> record, WriteContext ctx);

    /**
     * Called once with all of a partition's records from one poll, before any of them is
     * dispatched, so a handler can look up the state they will touch in one go. Does nothing
     * unless a handler overrides it.
     */
    public void prepareBatch(List<ConsumerRecord<String, byte[]>> records, WriteContext ctx) {
    }

    /**
     * Called by {@link CompositeTopicHandler} with a poll's records already parsed, before any of
     * them is handled, so a handler under it can look up the state they will touch in one go.
     * Does nothing unless a handler overrides it.
     */
    protected void prepareMessages(List<T> messages, WriteContext ctx) throws RocksDBException {
    }

    /** Called by the consumer dispatch loop; bridges raw bytes to the typed handle(). */
    public final void dispatch(ConsumerRecord<String, byte[]> raw, WriteContext ctx) {
        T value;
        try {
            value = parse(raw.value());
        } catch (Exception e) {
            throw new RuntimeException("Failed to parse value from topic " + raw.topic(), e);
        }
        ConsumerRecord<String, T> typed = new ConsumerRecord<>(
                raw.topic(), raw.partition(), raw.offset(), raw.key(), value);
        handle(typed, ctx);
    }
}
