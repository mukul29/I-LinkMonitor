package com.linkmonitor.kafka.consumer.handler;

import com.google.protobuf.InvalidProtocolBufferException;
import com.linkmonitor.kafka.consumer.LinkEventProto.InvertedIndexDelta;
import com.linkmonitor.kafka.consumer.store.WriteContext;
import com.linkmonitor.kafka.consumer.store.StateStore;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.rocksdb.RocksDBException;

import java.nio.ByteBuffer;
import java.util.HashMap;
import java.util.Map;

/**
 * IND handler for unary inclusion dependency bookkeeping per partition.
 *
 * Phase 1 note: the AttributeRegistry dependency has been removed. The actual
 * membership/pairMissing ENTER-LEAVE algorithm is intentionally not implemented
 * yet — it comes back in Phase 2, sourcing the known-attributes set locally
 * from the consumer's own state (ctx.violations().keySet()) instead of a
 * separate registry fetched from the master. PairRef and loadPairMissing stay
 * here because ConsumerWorker/WriteContext already depend on their shapes.
 */
public class IndHandler extends TopicHandler<InvertedIndexDelta> {

    /** Directed pairMissing(src -> tgt) reference; source/target are (fileId, columnId) attributes. */
    public record PairRef(int srcFile, int srcCol, int tgtFile, int tgtCol) {}

    @Override
    protected InvertedIndexDelta parse(byte[] bytes) throws InvalidProtocolBufferException {
        return InvertedIndexDelta.parseFrom(bytes);
    }

    @Override
    protected void handle(ConsumerRecord<String, InvertedIndexDelta> record, WriteContext ctx) {
        // Intentionally left blank for Phase 1. IND membership/pairMissing logic
        // is reintroduced in Phase 2, without any AttributeRegistry dependency.
    }

    /** Loads the partition-local pairMissing map from RocksDB into an in-memory map. */
    public static Map<PairRef, Integer> loadPairMissing(StateStore store)
            throws RocksDBException {
        Map<PairRef, Integer> result = new HashMap<>();
        byte[] from = { UccStateKeys.PAIRMISSING_PREFIX };
        byte[] to   = { (byte) (UccStateKeys.PAIRMISSING_PREFIX + 1) };
        store.scan(from, to, (key, value) -> {
            ByteBuffer buf = ByteBuffer.wrap(key, 1, 16);
            int sFile = buf.getInt();
            int sCol  = buf.getInt();
            int tFile = buf.getInt();
            int tCol  = buf.getInt();
            int num = UccStateKeys.decodeInt(value);
            result.put(new PairRef(sFile, sCol, tFile, tCol), num);
        });
        return result;
    }
}