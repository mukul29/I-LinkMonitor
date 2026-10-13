package com.linkmonitor.kafka.consumer.handler.ucc;

import com.google.protobuf.InvalidProtocolBufferException;
import com.linkmonitor.kafka.consumer.LinkEventProto.InvertedIndexDelta;
import com.linkmonitor.kafka.consumer.handler.common.TopicHandler;
import com.linkmonitor.kafka.consumer.handler.common.UccStateKeys;
import com.linkmonitor.kafka.consumer.store.FrequencyTransition;
import com.linkmonitor.kafka.consumer.store.WriteContext;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.rocksdb.RocksDBException;

import java.util.Map;
import java.util.Objects;

public class UccHandler extends TopicHandler<InvertedIndexDelta> {

    @Override
    protected InvertedIndexDelta parse(byte[] bytes) throws InvalidProtocolBufferException {
        return InvertedIndexDelta.parseFrom(bytes);
    }

    @Override
    public void handle(ConsumerRecord<String, InvertedIndexDelta> record, WriteContext ctx) {
        InvertedIndexDelta msg = record.value();
        int fileId = msg.getFileId();
        String value = msg.getValue();
        Map<Long, Integer> violations = ctx.violations();

        for (Map.Entry<Integer, Integer> entry : msg.getColumnDeltasMap().entrySet()) {
            int columnId = entry.getKey();

            // Register column attribute as known attribute in WriteContext
            long packed = UccStateKeys.packId(fileId, columnId);
            ctx.registerAttribute(packed);

            byte[] countKey = UccStateKeys.countKey(fileId, columnId, value);

            try {
                // The authoritative frequency has already been updated by FrequencyProcessor and
                // recorded into the WriteContext. Consume that recorded transition instead of
                // reading and updating the count again.
                FrequencyTransition t = Objects.requireNonNull(ctx.getTransition(countKey),
                        "Expected FrequencyTransition for count key");

                int oldCount = t.oldCount;
                int newCount = t.newCount;

                Integer current = violations.get(packed);
                int oldViolations = current == null ? 0 : current;
                int newViolations = oldViolations;

                // A violation exists when count > 1 (same value seen in >1 row for this column).
                if (oldCount <= 1 && newCount > 1) {
                    newViolations++;
                } else if (oldCount > 1 && newCount <= 1) {
                    newViolations--;
                }

                // Only write the v: key when it actually changes — most deltas don't cross
                // the 1<->2 boundary, so the WriteBatch stays smaller.
                if (newViolations != oldViolations || current == null) {
                    violations.put(packed, newViolations);
                    ctx.put(UccStateKeys.violationKey(fileId, columnId),
                            UccStateKeys.encodeInt(newViolations));
                }

            } catch (RocksDBException e) {
                throw new RuntimeException(
                        "Failed to update UCC state for file=" + fileId + " col=" + columnId, e);
            }
        }
    }
}
