package com.linkmonitor.kafka.consumer.handler.fds;
import com.linkmonitor.kafka.consumer.handler.common.StateKeys;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Binary key/value encoding for the FD RocksDB buckets and validation tracking.
 *
 * Bucket 1 — FD_ROW (prefix 0x06):
 *   Stores a full row snapshot, written only for messages where lhsColId is the
 *   leftmost column (i.e. lhsColId < every rhsColId). This gives us a "tabular DB"
 *   where reading lhsColId=A + rhs={B:c, C:v} reconstructs the row A=s, B=c, C=v
 *   left to right.
 *   Key layout  : [0x06][int32 fileId][int32 lhsColId][UTF-8 lhsValue]
 *   Value layout: repeated [ int32 rhsColId | int32 valueLen | UTF-8 rhsValue ]
 *
 * Bucket 2 — FD Real-Time Validation:
 *   1. Pair Count (prefix 0x07):
 *      Tracks pair_count(a, b) for directed pair (lhsCol -> rhsCol).
 *      Key layout  : [0x07][int32 fileId][int32 lhsColId][int32 rhsColId][int32 lhsValLen][UTF-8 lhsVal][UTF-8 rhsVal]
 *      Value layout: [int32 count]
 *
 *   2. Distinct Targets (prefix 0x08):
 *      Tracks distinct_targets(a) for directed pair (lhsCol -> rhsCol).
 *      Key layout  : [0x08][int32 fileId][int32 lhsColId][int32 rhsColId][UTF-8 lhsValue]
 *      Value layout: [int32 distinctCount]
 *
 *   3. Violations (prefix 0x09):
 *      Tracks violations(A -> B) across the partition.
 *      Key layout  : [0x09][int32 fileId][int32 lhsColId][int32 rhsColId]
 *      Value layout: [int32 violationCount]
 */
public final class FdsKeys {

    private FdsKeys() {}

    // -------------------------------------------------------------------------
    // Bucket 1 — FD_ROW keys
    // -------------------------------------------------------------------------

    /**
     * Key for Bucket 1: the row stored under (fileId, lhsColId, lhsValue).
     * Layout: [0x06][int32 fileId][int32 lhsColId][UTF-8 lhsValue]
     */
    public static byte[] fdRowKey(int fileId, int lhsColId, String lhsValue) {
        byte[] valBytes = lhsValue.getBytes(StandardCharsets.UTF_8);
        return ByteBuffer.allocate(1 + 4 + 4 + valBytes.length)
                .put(StateKeys.FD_ROW_PREFIX)
                .putInt(fileId)
                .putInt(lhsColId)
                .put(valBytes)
                .array();
    }

    /**
     * Encodes the rhs map into bytes.
     * Layout: repeated [ int32 rhsColId | int32 valueLen | UTF-8 rhsValue ]
     */
    public static byte[] encodeFdRowValue(Map<Integer, String> rhsColumns) {
        // First pass: measure total size needed
        int totalSize = 0;
        for (Map.Entry<Integer, String> entry : rhsColumns.entrySet()) {
            byte[] v = entry.getValue().getBytes(StandardCharsets.UTF_8);
            totalSize += 4 + 4 + v.length;  // colId + valLen + valBytes
        }

        ByteBuffer buf = ByteBuffer.allocate(totalSize);
        for (Map.Entry<Integer, String> entry : rhsColumns.entrySet()) {
            byte[] v = entry.getValue().getBytes(StandardCharsets.UTF_8);
            buf.putInt(entry.getKey());
            buf.putInt(v.length);
            buf.put(v);
        }
        return buf.array();
    }

    /**
     * Decodes the rhs map from bytes stored in Bucket 1.
     * Returns a map of { rhsColId -> rhsValue }.
     */
    public static Map<Integer, String> decodeFdRowValue(byte[] bytes) {
        Map<Integer, String> result = new LinkedHashMap<>();
        ByteBuffer buf = ByteBuffer.wrap(bytes);
        while (buf.remaining() >= 8) {  // at least colId(4) + valLen(4)
            int colId  = buf.getInt();
            int valLen = buf.getInt();
            if (valLen < 0 || valLen > buf.remaining()) break;  // corrupt, stop safely
            byte[] valBytes = new byte[valLen];
            buf.get(valBytes);
            result.put(colId, new String(valBytes, StandardCharsets.UTF_8));
        }
        return result;
    }

    // -------------------------------------------------------------------------
    // Bucket 2 — FD Pair Count, Distinct Targets, and Violations keys
    // -------------------------------------------------------------------------

    /**
     * Key for Bucket 2 pair_count(a, b): occurrences of (lhsValue, rhsValue) for directed pair (lhsColId -> rhsColId).
     * Layout: [0x07][int32 fileId][int32 lhsColId][int32 rhsColId][int32 lhsValLen][UTF-8 lhsVal][UTF-8 rhsVal]
     */
    public static byte[] fdPairCountKey(int fileId, int lhsColId, int rhsColId,
                                        String lhsValue, String rhsValue) {
        byte[] lhsBytes = lhsValue.getBytes(StandardCharsets.UTF_8);
        byte[] rhsBytes = rhsValue.getBytes(StandardCharsets.UTF_8);
        return ByteBuffer.allocate(1 + 4 + 4 + 4 + 4 + lhsBytes.length + rhsBytes.length)
                .put(StateKeys.FD_PAIR_PREFIX)
                .putInt(fileId)
                .putInt(lhsColId)
                .putInt(rhsColId)
                .putInt(lhsBytes.length)
                .put(lhsBytes)
                .put(rhsBytes)
                .array();
    }

    /** Alias for {@link #fdPairCountKey}. */
    public static byte[] fdPairKey(int fileId, int lhsColId, int rhsColId,
                                   String lhsValue, String rhsValue) {
        return fdPairCountKey(fileId, lhsColId, rhsColId, lhsValue, rhsValue);
    }

    /**
     * Key for distinct_targets(a): how many distinct RHS values an LHS value maps to for (lhsColId -> rhsColId).
     * Layout: [0x08][int32 fileId][int32 lhsColId][int32 rhsColId][UTF-8 lhsValue]
     */
    public static byte[] fdDistinctTargetsKey(int fileId, int lhsColId, int rhsColId, String lhsValue) {
        byte[] valBytes = lhsValue.getBytes(StandardCharsets.UTF_8);
        return ByteBuffer.allocate(1 + 4 + 4 + 4 + valBytes.length)
                .put(StateKeys.FD_DISTINCT_TARGETS_PREFIX)
                .putInt(fileId)
                .putInt(lhsColId)
                .putInt(rhsColId)
                .put(valBytes)
                .array();
    }

    /** Backward compatibility for previous 4-arg fdPairKey. */
    public static byte[] fdPairKey(int fileId, int lhsColId, int rhsColId, String lhsValue) {
        return fdDistinctTargetsKey(fileId, lhsColId, rhsColId, lhsValue);
    }

    /**
     * Key for violations(A -> B): count of LHS values that have >= 2 distinct RHS targets for (lhsColId -> rhsColId).
     * Layout: [0x09][int32 fileId][int32 lhsColId][int32 rhsColId]
     */
    public static byte[] fdViolationKey(int fileId, int lhsColId, int rhsColId) {
        return ByteBuffer.allocate(1 + 4 + 4 + 4)
                .put(StateKeys.FD_VIOLATION_PREFIX)
                .putInt(fileId)
                .putInt(lhsColId)
                .putInt(rhsColId)
                .array();
    }

    /**
     * Encodes the pair value: the first RHS value seen + the current violation count.
     */
    public static byte[] encodeFdPairValue(String firstRhsValue, int violationCount) {
        byte[] rhsBytes = firstRhsValue.getBytes(StandardCharsets.UTF_8);
        return ByteBuffer.allocate(4 + rhsBytes.length + 4)
                .putInt(rhsBytes.length)
                .put(rhsBytes)
                .putInt(violationCount)
                .array();
    }

    /**
     * Decodes the first RHS value from a pair value byte array.
     */
    public static String decodeFirstRhsValue(byte[] bytes) {
        ByteBuffer buf = ByteBuffer.wrap(bytes);
        int len = buf.getInt();
        byte[] rhsBytes = new byte[len];
        buf.get(rhsBytes);
        return new String(rhsBytes, StandardCharsets.UTF_8);
    }

    /**
     * Decodes the violation count from a pair value byte array.
     */
    public static int decodeViolationCount(byte[] bytes) {
        ByteBuffer buf = ByteBuffer.wrap(bytes);
        int len = buf.getInt();
        buf.position(buf.position() + len);  // skip past the firstRhsValue string
        return buf.getInt();
    }

    /**
     * Re-encodes a pair value with the same firstRhsValue but an incremented violation count.
     */
    public static byte[] incrementViolationCount(byte[] existing) {
        int oldCount = decodeViolationCount(existing);
        String firstRhsValue = decodeFirstRhsValue(existing);
        return encodeFdPairValue(firstRhsValue, oldCount + 1);
    }
}

