package com.linkmonitor.kafka.consumer.handler.fds;

import com.linkmonitor.kafka.consumer.handler.common.StateKeys;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Binary key/value encoding for the FD co-occurrence RocksDB bucket (prefix 0x06).
 *
 * One bucket, one key per directed pair + LHS value:
 *   Key:   [0x06][int32 fileId][int32 lhsColId][int32 rhsColId][UTF-8 lhsValue]
 *   Value: serialized map { rhsValue -> count }
 *
 * Example — dataset xyz.csv:
 *   A, B, C
 *   s, x, i      (row 1)
 *   s, x, u      (row 2)
 *   d, y, a      (row 3)
 *   d, h, a      (row 4)
 *   s, x, j      (row 5)
 *
 * After processing, key [file=xyz, lhs=A, rhs=B, val="s"] holds:
 *   { "x": 3 }           — s always maps to x in col B, count=3 rows
 *
 * Key [file=xyz, lhs=A, rhs=C, val="s"] holds:
 *   { "i": 1, "u": 1, "j": 1 }  — s maps to 3 different values in C → FD A->C violated for "s"
 *
 * Key [file=xyz, lhs=A, rhs=B, val="d"] holds:
 *   { "y": 1, "h": 1 }          — d maps to 2 different values in B → FD A->B violated for "d"
 *
 * FD violation check: if map.size() > 1, the FD lhsCol -> rhsCol is violated for that lhsValue.
 *
 * Delete handling: decrement count for the rhsValue; remove entry if count <= 0;
 * delete the entire key from RocksDB if the map becomes empty.
 */
public final class FdsKeys {

    private FdsKeys() {}

    // -------------------------------------------------------------------------
    // Key construction
    // -------------------------------------------------------------------------

    /**
     * Builds the RocksDB key for one directed pair (lhsColId -> rhsColId) and one lhsValue.
     * Layout: [0x06][int32 fileId][int32 lhsColId][int32 rhsColId][UTF-8 lhsValue]
     */
    public static byte[] fdKey(int fileId, int lhsColId, int rhsColId, String lhsValue) {
        byte[] valBytes = lhsValue.getBytes(StandardCharsets.UTF_8);
        return ByteBuffer.allocate(1 + 4 + 4 + 4 + valBytes.length)
                .put(StateKeys.FD_PREFIX)
                .putInt(fileId)
                .putInt(lhsColId)
                .putInt(rhsColId)
                .put(valBytes)
                .array();
    }

    // -------------------------------------------------------------------------
    // Value encoding/decoding: map of { rhsValue -> count }
    // -------------------------------------------------------------------------

    /**
     * Encodes a { rhsValue -> count } map into bytes.
     *
     * Layout:
     *   [int32 numberOfEntries]
     *   for each entry:
     *     [int32 rhsValueLength][UTF-8 rhsValue][int32 count]
     */
    public static byte[] encodeCountMap(Map<String, Integer> countMap) {
        // First pass: measure total size
        int totalSize = 4; // numberOfEntries
        for (Map.Entry<String, Integer> entry : countMap.entrySet()) {
            byte[] keyBytes = entry.getKey().getBytes(StandardCharsets.UTF_8);
            totalSize += 4 + keyBytes.length + 4; // valLen + valBytes + count
        }

        ByteBuffer buf = ByteBuffer.allocate(totalSize);
        buf.putInt(countMap.size());
        for (Map.Entry<String, Integer> entry : countMap.entrySet()) {
            byte[] keyBytes = entry.getKey().getBytes(StandardCharsets.UTF_8);
            buf.putInt(keyBytes.length);
            buf.put(keyBytes);
            buf.putInt(entry.getValue());
        }
        return buf.array();
    }

    /**
     * Decodes bytes back into a { rhsValue -> count } map.
     * Returns a mutable LinkedHashMap so callers can modify it directly.
     */
    public static Map<String, Integer> decodeCountMap(byte[] bytes) {
        Map<String, Integer> result = new LinkedHashMap<>();
        ByteBuffer buf = ByteBuffer.wrap(bytes);

        int numEntries = buf.getInt();
        for (int i = 0; i < numEntries; i++) {
            int valLen = buf.getInt();
            byte[] valBytes = new byte[valLen];
            buf.get(valBytes);
            int count = buf.getInt();
            result.put(new String(valBytes, StandardCharsets.UTF_8), count);
        }
        return result;
    }
}