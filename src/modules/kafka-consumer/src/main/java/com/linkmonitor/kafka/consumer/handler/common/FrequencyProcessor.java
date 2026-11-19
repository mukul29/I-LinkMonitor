package com.linkmonitor.kafka.consumer.handler.common;

import com.linkmonitor.kafka.consumer.LinkEventProto.InvertedIndexDelta;
import com.linkmonitor.kafka.consumer.store.WriteContext;
import org.rocksdb.RocksDBException;

import java.util.Map;

/**
 * Performs authoritative frequency updates for (file,column,value) keys exactly once per message.
 * The updates go through {@link FrequencyWriteContext}, which stages them into the batch and
 * keeps each column's transition, so downstream handlers can compute violation/membership
 * changes without updating the counts again.
 */
public final class FrequencyProcessor {

    private FrequencyProcessor() {}

    public static void process(InvertedIndexDelta msg, WriteContext ctx) throws RocksDBException {
        FrequencyWriteContext counts = ctx.frequencies();
        counts.startMessage();
        for (Map.Entry<Integer, Integer> entry : msg.getColumnDeltasMap().entrySet()) {
            counts.apply(msg.getFileId(), entry.getKey(), msg.getValue(), entry.getValue());
        }
    }
}
