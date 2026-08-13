package com.linkmonitor.kafka.consumer.handler;

import com.google.protobuf.InvalidProtocolBufferException;
import com.linkmonitor.kafka.consumer.LinkEventProto.InvertedIndexDelta;
import com.linkmonitor.kafka.consumer.store.WriteContext;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.rocksdb.RocksDBException;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;

/**
 * Incremental unary IND handler. Consumes InvertedIndexDelta messages and discovers
 * unary inclusion dependencies between attributes identified by (dataset_id, file_id, column_id).
 *
 * State is persisted under a separate IND namespace so UCC keys remain untouched.
 */
public class IndHandler extends TopicHandler<InvertedIndexDelta> {

    @Override
    protected InvertedIndexDelta parse(byte[] bytes) throws InvalidProtocolBufferException {
        return InvertedIndexDelta.parseFrom(bytes);
    }

    @Override
    protected void handle(ConsumerRecord<String, InvertedIndexDelta> record, WriteContext ctx) {
        InvertedIndexDelta msg = record.value();
        String datasetId = msg.getDatasetId();
        int fileId = msg.getFileId();
        String value = msg.getValue();

        for (var entry : msg.getColumnDeltasMap().entrySet()) {
            int columnId = entry.getKey();
            int delta = entry.getValue();

            try {
                processDelta(ctx, datasetId, fileId, columnId, value, delta);
            } catch (Exception e) {
                throw new RuntimeException("IND handler failed", e);
            }
        }
    }

    private void processDelta(WriteContext ctx, String ds, int fileId, int colId, String value, int delta) throws RocksDBException {
        byte[] freqKey = IndStateKeys.freqKey(ds, fileId, colId, value);
        int oldFreq = IndStateKeys.decodeInt(ctx.get(freqKey));
        int newFreq = Math.max(0, oldFreq + delta);
        if (newFreq == oldFreq) return; // nothing changed

        boolean oldPresent = oldFreq > 0;
        boolean newPresent = newFreq > 0;

        byte[] attrId = IndStateKeys.attrIdBytes(ds, fileId, colId);
        // ensure attribute is registered BEFORE persisting the new frequency so initialization
        // sees the old (pre-change) state.
        ensureAttributeRegistered(ctx, ds, fileId, colId);

        // persist new frequency (store zero to represent absence)
        ctx.put(freqKey, IndStateKeys.encodeInt(newFreq));

        if (!oldPresent && newPresent) {
            // presence gained
            onValueGained(ctx, ds, fileId, colId, value, attrId);
        } else if (oldPresent && !newPresent) {
            // presence lost
            onValueLost(ctx, ds, fileId, colId, value, attrId);
        }
    }

    private void ensureAttributeRegistered(WriteContext ctx, String ds, int f, int c) throws RocksDBException {
        byte[] regKey = IndStateKeys.attrRegistryKey(ds, f, c);
        if (ctx.get(regKey) == null) {
            ctx.put(regKey, new byte[]{1});
            // add to global attribute list stored under special value "__IND_ATTR_LIST__"
            byte[] listKey = IndStateKeys.valueAttrsKey("__IND_ATTR_LIST__");
            byte[] blob = ctx.get(listKey);
            byte[] id = IndStateKeys.attrIdBytes(ds, f, c);
            byte[] newBlob = appendAttrId(blob, id);
            ctx.put(listKey, newBlob);

            // Initialize pairMissing counters between this new attribute and existing attributes using global value list
            List<byte[]> allAttrs = parseAttrIdList(newBlob); // includes the new attr
            List<String> allValues = parseValueList(ctx.get(IndStateKeys.valueAttrsKey("__IND_VALUE_LIST__")));
            byte[] newAttrId = IndStateKeys.attrIdBytes(ds, f, c);
            AttrId newA = decodeAttrId(newAttrId);
            for (byte[] bId : allAttrs) {
                if (Arrays.equals(bId, newAttrId)) continue;
                AttrId b = decodeAttrId(bId);
                int missing = 0;
                for (String val : allValues) {
                    int freqB = IndStateKeys.decodeInt(ctx.get(IndStateKeys.freqKey(b.datasetId, b.fileId, b.colId, val)));
                    int freqA = IndStateKeys.decodeInt(ctx.get(IndStateKeys.freqKey(newA.datasetId, newA.fileId, newA.colId, val)));
                    if (freqB > 0 && freqA == 0) missing++;
                }
                // set pairMissing(b, newA)
                ctx.put(IndStateKeys.pairMissingKey(b.datasetId, b.fileId, b.colId, newA.datasetId, newA.fileId, newA.colId), IndStateKeys.encodeInt(missing));

                // also initialize pairMissing(newA, b)
                int missing2 = 0;
                for (String val : allValues) {
                    int freqA2 = IndStateKeys.decodeInt(ctx.get(IndStateKeys.freqKey(newA.datasetId, newA.fileId, newA.colId, val)));
                    int freqB2 = IndStateKeys.decodeInt(ctx.get(IndStateKeys.freqKey(b.datasetId, b.fileId, b.colId, val)));
                    if (freqA2 > 0 && freqB2 == 0) missing2++;
                }
                ctx.put(IndStateKeys.pairMissingKey(newA.datasetId, newA.fileId, newA.colId, b.datasetId, b.fileId, b.colId), IndStateKeys.encodeInt(missing2));
            }
        }
    }

    private void onValueGained(WriteContext ctx, String ds, int f, int c, String value, byte[] attrId) throws RocksDBException {
        // read existing attributes that have this value
        byte[] vKey = IndStateKeys.valueAttrsKey(value);
        byte[] blob = ctx.get(vKey);
        List<byte[]> existingAttrs = parseAttrIdList(blob);

        // For every existing attribute E that currently has value, decrement missingCount(E, A)
        for (byte[] eId : existingAttrs) {
            // decode eId to get dataset/file/col for constructing pair key
            AttrId e = decodeAttrId(eId);
            AttrId a = decodeAttrId(attrId);
            byte[] pairEA = IndStateKeys.pairMissingKey(e.datasetId, e.fileId, e.colId, a.datasetId, a.fileId, a.colId);
            int old = IndStateKeys.decodeInt(ctx.get(pairEA));
            ctx.put(pairEA, IndStateKeys.encodeInt(Math.max(0, old - 1)));
        }

        // For every attribute B in global attribute list (all attributes seen), if B does NOT have value, increment missingCount(A,B)
        List<byte[]> allAttrs = parseAttrIdList(ctx.get(IndStateKeys.valueAttrsKey("__IND_ATTR_LIST__")));
        AttrId a = decodeAttrId(attrId);
        for (byte[] bId : allAttrs) {
            if (Arrays.equals(bId, attrId)) continue;
            AttrId b = decodeAttrId(bId);
            byte[] freqB = IndStateKeys.freqKey(b.datasetId, b.fileId, b.colId, value);
            int bFreq = IndStateKeys.decodeInt(ctx.get(freqB));
            byte[] pairAB = IndStateKeys.pairMissingKey(a.datasetId, a.fileId, a.colId, b.datasetId, b.fileId, b.colId);
            int old = IndStateKeys.decodeInt(ctx.get(pairAB));
            if (bFreq == 0) {
                ctx.put(pairAB, IndStateKeys.encodeInt(old + 1));
            }
        }

        // add attribute to value->attrs list (avoid duplicates)
        if (!containsAttr(existingAttrs, attrId)) {
            byte[] newBlob = appendAttrId(blob, attrId);
            ctx.put(vKey, newBlob);
        }

        // Also ensure value is listed in global value list
        byte[] allValuesKey = IndStateKeys.valueAttrsKey("__IND_VALUE_LIST__");
        byte[] valBlob = ctx.get(allValuesKey);
        if (!containsValue(parseValueList(valBlob), value)) {
            byte[] newValBlob = appendValue(valBlob, value);
            ctx.put(allValuesKey, newValBlob);
        }
    }

    private void onValueLost(WriteContext ctx, String ds, int f, int c, String value, byte[] attrId) throws RocksDBException {
        // read existing attributes that have this value
        byte[] vKey = IndStateKeys.valueAttrsKey(value);
        byte[] blob = ctx.get(vKey);
        List<byte[]> existingAttrs = parseAttrIdList(blob);

        // For every attribute E that still has value, increment missingCount(E, A)
        for (byte[] eId : existingAttrs) {
            if (Arrays.equals(eId, attrId)) continue; // skip self
            AttrId e = decodeAttrId(eId);
            AttrId a = decodeAttrId(attrId);
            byte[] pairEA = IndStateKeys.pairMissingKey(e.datasetId, e.fileId, e.colId, a.datasetId, a.fileId, a.colId);
            int old = IndStateKeys.decodeInt(ctx.get(pairEA));
            ctx.put(pairEA, IndStateKeys.encodeInt(old + 1));
        }

        // For every attribute B in global attribute list, if B does NOT have value, decrement missingCount(A,B)
        List<byte[]> allAttrs = parseAttrIdList(ctx.get(IndStateKeys.valueAttrsKey("__IND_ATTR_LIST__")));
        AttrId a = decodeAttrId(attrId);
        for (byte[] bId : allAttrs) {
            if (Arrays.equals(bId, attrId)) continue;
            AttrId b = decodeAttrId(bId);
            byte[] freqB = IndStateKeys.freqKey(b.datasetId, b.fileId, b.colId, value);
            int bFreq = IndStateKeys.decodeInt(ctx.get(freqB));
            byte[] pairAB = IndStateKeys.pairMissingKey(a.datasetId, a.fileId, a.colId, b.datasetId, b.fileId, b.colId);
            int old = IndStateKeys.decodeInt(ctx.get(pairAB));
            if (bFreq == 0) {
                ctx.put(pairAB, IndStateKeys.encodeInt(Math.max(0, old - 1)));
            }
        }

        // remove attribute from value->attrs list
        byte[] newBlob = removeAttrId(blob, attrId);
        ctx.put(vKey, newBlob);
    }

    // Helper: parse concatenated attrId entries where each entry is [int dsLen][ds bytes][int fileId][int colId]
    private List<byte[]> parseAttrIdList(byte[] blob) {
        List<byte[]> result = new ArrayList<>();
        if (blob == null || blob.length == 0) return result;
        int pos = 0;
        while (pos + 4 <= blob.length) {
            int dsLen = ByteBuffer.wrap(blob, pos, 4).getInt();
            int entryLen = 4 + dsLen + 4 + 4;
            if (pos + entryLen > blob.length) break;
            byte[] entry = Arrays.copyOfRange(blob, pos, pos + entryLen);
            result.add(entry);
            pos += entryLen;
        }
        return result;
    }

    private byte[] appendAttrId(byte[] blob, byte[] entry) {
        if (blob == null) return entry;
        byte[] out = Arrays.copyOf(blob, blob.length + entry.length);
        System.arraycopy(entry, 0, out, blob.length, entry.length);
        return out;
    }

    private byte[] removeAttrId(byte[] blob, byte[] entry) {
        List<byte[]> list = parseAttrIdList(blob);
        List<byte[]> outList = new ArrayList<>();
        for (byte[] e : list) if (!Arrays.equals(e, entry)) outList.add(e);
        // concat
        int total = outList.stream().mapToInt(e -> e.length).sum();
        byte[] out = new byte[total];
        int pos = 0;
        for (byte[] e : outList) {
            System.arraycopy(e, 0, out, pos, e.length);
            pos += e.length;
        }
        return out;
    }

    private boolean containsAttr(List<byte[]> list, byte[] entry) {
        for (byte[] e : list) if (Arrays.equals(e, entry)) return true;
        return false;
    }

    // Value list helpers: each entry [int len][value bytes]
    private List<String> parseValueList(byte[] blob) {
        List<String> result = new ArrayList<>();
        if (blob == null || blob.length == 0) return result;
        int pos = 0;
        while (pos + 4 <= blob.length) {
            int len = ByteBuffer.wrap(blob, pos, 4).getInt();
            if (pos + 4 + len > blob.length) break;
            byte[] v = Arrays.copyOfRange(blob, pos + 4, pos + 4 + len);
            result.add(new String(v, java.nio.charset.StandardCharsets.UTF_8));
            pos += 4 + len;
        }
        return result;
    }

    private byte[] appendValue(byte[] blob, String value) {
        byte[] v = value.getBytes(java.nio.charset.StandardCharsets.UTF_8);
        ByteBuffer bb = ByteBuffer.allocate(4 + v.length);
        bb.putInt(v.length);
        bb.put(v);
        byte[] entry = bb.array();
        if (blob == null) return entry;
        byte[] out = Arrays.copyOf(blob, blob.length + entry.length);
        System.arraycopy(entry, 0, out, blob.length, entry.length);
        return out;
    }

    private boolean containsValue(List<String> list, String v) {
        for (String s : list) if (Objects.equals(s, v)) return true;
        return false;
    }

    private AttrId decodeAttrId(byte[] id) {
        ByteBuffer bb = ByteBuffer.wrap(id);
        int dsLen = bb.getInt();
        byte[] ds = new byte[dsLen];
        bb.get(ds);
        int f = bb.getInt();
        int c = bb.getInt();
        return new AttrId(new String(ds, java.nio.charset.StandardCharsets.UTF_8), f, c);
    }

    private static final class AttrId {
        final String datasetId;
        final int fileId;
        final int colId;
        AttrId(String d, int f, int c) { this.datasetId = d; this.fileId = f; this.colId = c; }
    }
}
