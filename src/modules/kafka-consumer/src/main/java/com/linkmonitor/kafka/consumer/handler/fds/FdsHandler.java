package com.linkmonitor.kafka.consumer.handler.fds;

import com.linkmonitor.kafka.consumer.handler.common.TopicHandler;
import com.linkmonitor.kafka.consumer.store.WriteContext;
import org.apache.kafka.clients.consumer.ConsumerRecord;

/**
 * Stub handler for the FD topic. The FD payload schema is not yet defined,
 * so we keep the value type as {@code byte[]} and just log the size.
 * TODO: swap T to the real FD proto message once it lands and parse via parseFrom.
 */
public class FdsHandler extends TopicHandler<byte[]> {

    @Override
    protected byte[] parse(byte[] bytes) {
        return bytes;
    }

    @Override
    public void handle(ConsumerRecord<String, byte[]> record, WriteContext ctx) {
        int len = record.value() == null ? 0 : record.value().length;
        System.out.printf(
                "[FDS] [%s p=%d off=%d] key=%s payload=%d bytes%n",
                record.topic(),
                record.partition(),
                record.offset(),
                record.key(),
                len
        );
    }
}
