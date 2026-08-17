package com.linkmonitor.kafka.consumer.handler;

import com.linkmonitor.kafka.consumer.LinkEventProto.InvertedIndexDelta;
import com.linkmonitor.kafka.consumer.store.WriteContext;
import com.linkmonitor.kafka.consumer.handler.UccStateKeys;
import org.rocksdb.RocksDBException;

/**
 * Performs authoritative frequency updates for (file,column,value) keys exactly once per message.
 * Writes updated counts into the WriteContext batch and records transitions into the context
 * so UccHandler can compute violation deltas without re-updating counts.
 */
public final class FrequencyProcessor {

    private FrequencyProcessor() {}

    public static void process(InvertedIndexDelta msg, WriteContext ctx) throws RocksDBException {
        int fileId = msg.getFileId();
        String value = msg.getValue();

        for (java.util.Map.Entry<Integer, Integer> entry : msg.getColumnDeltasMap().entrySet()) {
            int columnId = entry.getKey();
            int delta = entry.getValue();

            byte[] countKey = UccStateKeys.countKey(fileId, columnId, value);

            int oldCount = UccStateKeys.decodeInt(ctx.get(countKey));
            int newCount = Math.max(0, oldCount + delta);

            // Stage the authoritative count change into the batch and cache.
            ctx.put(countKey, UccStateKeys.encodeInt(newCount));

            // Record the transition for handlers to consume.
            ctx.recordTransition(countKey, oldCount, newCount);
        }
    }
}
