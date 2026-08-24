package com.linkmonitor.kafka.consumer.handler;

import com.google.protobuf.InvalidProtocolBufferException;
import com.linkmonitor.kafka.consumer.LinkEventProto.InvertedIndexDelta;
import com.linkmonitor.kafka.consumer.store.WriteContext;
import com.linkmonitor.kafka.consumer.MasterCatalogProto.CatalogSnapshot;
import com.linkmonitor.kafka.consumer.MasterCatalogProto.FileMetadata;
import com.linkmonitor.kafka.consumer.AttributeRegistry;
import com.linkmonitor.kafka.consumer.store.FrequencyTransition;
import com.linkmonitor.kafka.consumer.util.AttributeIdUtils;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import com.linkmonitor.kafka.consumer.store.StateStore;
import org.rocksdb.RocksDBException;

import java.nio.ByteBuffer;
import java.util.*;

/**
 * IND handler implementing unary inclusion dependency local bookkeeping per partition.
 */
public class IndHandler extends TopicHandler<InvertedIndexDelta> {

    public static final class PairRef {
        public final int srcFile;
        public final int srcCol;
        public final int tgtFile;
        public final int tgtCol;

        public PairRef(int srcFile, int srcCol, int tgtFile, int tgtCol) {
            this.srcFile = srcFile; this.srcCol = srcCol; this.tgtFile = tgtFile; this.tgtCol = tgtCol;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (!(o instanceof PairRef)) return false;
            PairRef p = (PairRef) o;
            return srcFile==p.srcFile && srcCol==p.srcCol && tgtFile==p.tgtFile && tgtCol==p.tgtCol;
        }

        @Override
        public int hashCode() {
            return Objects.hash(srcFile, srcCol, tgtFile, tgtCol);
        }
    }

    private final AttributeRegistry registry;

    public IndHandler(AttributeRegistry registry) {
        this.registry = registry;
    }

    @Override
    protected InvertedIndexDelta parse(byte[] bytes) throws InvalidProtocolBufferException {
        return InvertedIndexDelta.parseFrom(bytes);
    }

    @Override
    protected void handle(ConsumerRecord<String, InvertedIndexDelta> record, WriteContext ctx) {
        InvertedIndexDelta msg = record.value();
        int fileId = msg.getFileId();
        String value = msg.getValue();

        for (Map.Entry<Integer, Integer> entry : msg.getColumnDeltasMap().entrySet()) {
            int columnId = entry.getKey();
            // FrequencyProcessor already recorded transition into ctx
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
                } else {
                    // no membership change
                }
            } catch (RocksDBException e) {
                throw new RuntimeException("Failed to update IND state for file="+fileId+" col="+columnId, e);
            }
        }
    }

    private void handleEnter(String value, int fileId, int columnId, WriteContext ctx) throws RocksDBException {
        // S = attributes currently containing value BEFORE adding X
        Set<Long> present = loadMembershipPacked(value, ctx);

        // For every Y in present: decrement pairMissing(Y,X)
        for (long packed : present) {
            int yf = AttributeUtils.unpackFileId(packed);
            int yc = AttributeUtils.unpackColumnId(packed);
            if (yf == fileId && yc == columnId) continue; // skip self
            // decrement pairMissing(Y -> X)
            int old = UccStateKeys.decodeInt(ctx.get(UccStateKeys.pairMissingKey(yf, yc, fileId, columnId)));
            int ne = Math.max(0, old - 1);
            ctx.put(UccStateKeys.pairMissingKey(yf, yc, fileId, columnId), UccStateKeys.encodeInt(ne));
            // update in-memory map
            Map<PairRef, Integer> pm = ctx.pairMissing();
            if (pm != null) {
                PairRef pr = new PairRef(yf, yc, fileId, columnId);
                pm.put(pr, ne);
            }
        }

        // For every registered Y not in present and not X: increment pairMissing(X,Y)
        for (AttributeRegistry.Attribute attr : registry.allAttributes()) {
            if (attr.fileId == fileId && attr.columnId == columnId) continue; // skip self
            long packed = AttributeIdUtils.pack(attr.fileId, attr.columnId);
            if (present.contains(packed)) continue; // already present
            // increment pairMissing(X -> Y)
            int old = UccStateKeys.decodeInt(ctx.get(UccStateKeys.pairMissingKey(fileId, columnId, attr.fileId, attr.columnId)));
            int ne = old + 1;
            ctx.put(UccStateKeys.pairMissingKey(fileId, columnId, attr.fileId, attr.columnId), UccStateKeys.encodeInt(ne));
            Map<PairRef, Integer> pm = ctx.pairMissing();
            if (pm != null) pm.put(new PairRef(fileId, columnId, attr.fileId, attr.columnId), ne);
        }

        // Finally add membership (value -> X)
        ctx.put(UccStateKeys.membershipKey(value, fileId, columnId), new byte[] {1});
    }

    private void handleLeave(String value, int fileId, int columnId, WriteContext ctx) throws RocksDBException {
        // S = attributes currently containing value BEFORE removing X (so includes X)
        Set<Long> present = loadMembershipPacked(value, ctx);

        // For every Y in present where Y != X: increment pairMissing(Y,X)
        for (long packed : present) {
            int yf = AttributeIdUtils.unpackFileId(packed);
            int yc = AttributeIdUtils.unpackColumnId(packed);
            if (yf == fileId && yc == columnId) continue;
            int old = UccStateKeys.decodeInt(ctx.get(UccStateKeys.pairMissingKey(yf, yc, fileId, columnId)));
            int ne = old + 1;
            ctx.put(UccStateKeys.pairMissingKey(yf, yc, fileId, columnId), UccStateKeys.encodeInt(ne));
            Map<PairRef, Integer> pm = ctx.pairMissing();
            if (pm != null) pm.put(new PairRef(yf, yc, fileId, columnId), ne);
        }

        // For every registered Y not in present and not X: decrement pairMissing(X,Y)
        for (AttributeRegistry.Attribute attr : registry.allAttributes()) {
            if (attr.fileId == fileId && attr.columnId == columnId) continue;
            long packed = AttributeIdUtils.pack(attr.fileId, attr.columnId);
            if (present.contains(packed)) continue; // present means Y had the value
            // decrement pairMissing(X -> Y)
            int old = UccStateKeys.decodeInt(ctx.get(UccStateKeys.pairMissingKey(fileId, columnId, attr.fileId, attr.columnId)));
            int ne = Math.max(0, old - 1);
            ctx.put(UccStateKeys.pairMissingKey(fileId, columnId, attr.fileId, attr.columnId), UccStateKeys.encodeInt(ne));
            Map<PairRef, Integer> pm = ctx.pairMissing();
            if (pm != null) pm.put(new PairRef(fileId, columnId, attr.fileId, attr.columnId), ne);
        }

        // Finally remove membership
        ctx.delete(UccStateKeys.membershipKey(value, fileId, columnId));
    }

    /** Returns set of packed (fileId<<32|colId) attributes that currently contain value in this partition. */
    private Set<Long> loadMembershipPacked(String value, WriteContext ctx) throws RocksDBException {
        // Use registry to check membership per-attribute so staged writes in ctx are visible via ctx.get
        Set<Long> result = new HashSet<>();
        for (AttributeRegistry.Attribute attr : registry.allAttributes()) {
            byte[] m = ctx.get(UccStateKeys.membershipKey(value, attr.fileId, attr.columnId));
            if (m != null) {
                result.add(AttributeIdUtils.pack(attr.fileId, attr.columnId));
            }
        }
        return result;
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
