package com.linkmonitor.kafka.consumer.handler.ind;

import com.google.protobuf.InvalidProtocolBufferException;
import com.linkmonitor.kafka.consumer.LinkEventProto.InvertedIndexDelta;
import com.linkmonitor.kafka.consumer.handler.common.TopicHandler;
import com.linkmonitor.kafka.consumer.handler.common.UccStateKeys;
import com.linkmonitor.kafka.consumer.store.FrequencyTransition;
import com.linkmonitor.kafka.consumer.store.StateStore;
import com.linkmonitor.kafka.consumer.store.WriteContext;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.rocksdb.RocksDBException;

import java.nio.ByteBuffer;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

/**
 * IND handler implementing unary inclusion dependency bookkeeping per partition.
 *
 * The "known attributes" universe for a partition is {@code ctx.violations().keySet()} —
 * every (fileId,columnId) this partition has ever touched, already populated by
 * {@link com.linkmonitor.kafka.consumer.handler.ucc.UccHandler} — instead of a registry fetched from the master.
 * {@link com.linkmonitor.kafka.consumer.handler.common.CompositeTopicHandler}
 * always runs UccHandler before IndHandler for the same message, so by the time this handler
 * processes any column of a message, that column's attribute is already in the known set.
 *
 * Membership presence is checked via {@link WriteContext#get}, not a raw RocksDB scan: a scan
 * only sees durably-committed state, so it would miss membership writes staged earlier in the
 * same poll batch. Point lookups go through the read cache and stay coherent with staged writes.
 */
public class IndHandler extends TopicHandler<InvertedIndexDelta> {

    /** Directed pairMissing(src -> tgt) reference; source/target are (fileId, columnId) attributes. */
    public record PairRef(int srcFile, int srcCol, int tgtFile, int tgtCol) {}

    @Override
    protected InvertedIndexDelta parse(byte[] bytes) throws InvalidProtocolBufferException {
        return InvertedIndexDelta.parseFrom(bytes);
    }

    @Override
    public void handle(ConsumerRecord<String, InvertedIndexDelta> record, WriteContext ctx) {
        InvertedIndexDelta msg = record.value();
        int fileId = msg.getFileId();
        String value = msg.getValue();

        for (Map.Entry<Integer, Integer> entry : msg.getColumnDeltasMap().entrySet()) {
            int columnId = entry.getKey();
            // FrequencyProcessor already recorded the transition into ctx.
            byte[] countKey = UccStateKeys.countKey(fileId, columnId, value);
            FrequencyTransition t = ctx.getTransition(countKey);
            if (t == null) continue; // defensive

            int oldCount = t.oldCount;
            int newCount = t.newCount;

            try {
                if (oldCount <= 0 && newCount > 0) {
                    // ENTER: value entered attribute (fileId,columnId)
                    handleEnter(value, fileId, columnId, ctx);
                } else if (oldCount > 0 && newCount <= 0) {
                    // LEAVE: value left attribute
                    handleLeave(value, fileId, columnId, ctx);
                }
                // 1<->2, 2<->1, 0->0: no membership change, nothing to do.
            } catch (RocksDBException e) {
                throw new RuntimeException("Failed to update IND state for file=" + fileId + " col=" + columnId, e);
            }
        }
    }

    private void handleEnter(String value, int fileId, int columnId, WriteContext ctx) throws RocksDBException {
        // present = attributes other than X=(fileId,columnId) that already contain value,
        // BEFORE X gains it (X's own membership key hasn't been written yet at this point).
        Set<Long> present = loadMembershipPacked(value, fileId, columnId, ctx);
        Set<Long> known = ctx.violations().keySet();

        // For every Y in present: decrement pairMissing(Y,X) -- Y already had V, X now does too,
        // so V no longer contributes to "in Y, not in X".
        for (long packed : present) {
            int yf = UccStateKeys.unpackFileId(packed);
            int yc = UccStateKeys.unpackColumnId(packed);
            adjustPairMissing(ctx, yf, yc, fileId, columnId, -1);
        }

        // For every known Y not in present and not X: increment pairMissing(X,Y) -- V is a new
        // "in X, not in Y" contribution.
        for (long packed : known) {
            int yf = UccStateKeys.unpackFileId(packed);
            int yc = UccStateKeys.unpackColumnId(packed);
            if (yf == fileId && yc == columnId) continue; // skip self
            if (present.contains(packed)) continue;
            adjustPairMissing(ctx, fileId, columnId, yf, yc, +1);
        }

        // Finally add membership (value -> X)
        ctx.put(UccStateKeys.membershipKey(value, fileId, columnId), new byte[] {1});
    }

    private void handleLeave(String value, int fileId, int columnId, WriteContext ctx) throws RocksDBException {
        // present = attributes other than X that currently contain value. X itself still holds
        // membership at this point in the LEAVE flow, but every loop below explicitly skips self,
        // so whether X is technically "present" never affects the result.
        Set<Long> present = loadMembershipPacked(value, fileId, columnId, ctx);
        Set<Long> known = ctx.violations().keySet();

        // For every Y in present: increment pairMissing(Y,X) -- Y still has V, X no longer does,
        // so V becomes a new "in Y, not in X" contribution.
        for (long packed : present) {
            int yf = UccStateKeys.unpackFileId(packed);
            int yc = UccStateKeys.unpackColumnId(packed);
            adjustPairMissing(ctx, yf, yc, fileId, columnId, +1);
        }

        // For every known Y not in present and not X: decrement pairMissing(X,Y) -- V no longer
        // contributes "in X, not in Y" since it isn't in X at all anymore.
        for (long packed : known) {
            int yf = UccStateKeys.unpackFileId(packed);
            int yc = UccStateKeys.unpackColumnId(packed);
            if (yf == fileId && yc == columnId) continue; // skip self
            if (present.contains(packed)) continue;
            adjustPairMissing(ctx, fileId, columnId, yf, yc, -1);
        }

        // Finally remove membership
        ctx.delete(UccStateKeys.membershipKey(value, fileId, columnId));
    }

    /**
     * Attributes other than (fileId,columnId) itself that currently contain value, scoped to
     * this partition's known-attributes set (ctx.violations().keySet()).
     */
    private Set<Long> loadMembershipPacked(String value, int fileId, int columnId, WriteContext ctx)
            throws RocksDBException {
        Set<Long> result = new HashSet<>();
        for (long packed : ctx.violations().keySet()) {
            int yf = UccStateKeys.unpackFileId(packed);
            int yc = UccStateKeys.unpackColumnId(packed);
            if (yf == fileId && yc == columnId) continue;
            byte[] m = ctx.get(UccStateKeys.membershipKey(value, yf, yc));
            if (m != null) {
                result.add(packed);
            }
        }
        return result;
    }

    /** Applies delta to pairMissing(src -> tgt), floored at 0, keeping RocksDB and the in-memory map in sync. */
    private void adjustPairMissing(WriteContext ctx, int srcFile, int srcCol, int tgtFile, int tgtCol, int delta)
            throws RocksDBException {
        byte[] key = UccStateKeys.pairMissingKey(srcFile, srcCol, tgtFile, tgtCol);
        int updated = Math.max(0, UccStateKeys.decodeInt(ctx.get(key)) + delta);
        ctx.put(key, UccStateKeys.encodeInt(updated));

        Map<PairRef, Integer> pm = ctx.pairMissing();
        if (pm != null) {
            pm.put(new PairRef(srcFile, srcCol, tgtFile, tgtCol), updated);
        }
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
