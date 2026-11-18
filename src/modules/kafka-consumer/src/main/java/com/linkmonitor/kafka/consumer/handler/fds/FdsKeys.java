package com.linkmonitor.kafka.consumer.handler.fds;

import com.linkmonitor.kafka.consumer.handler.common.StateKeys;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

/**
 * Keys for FD state: one count per (lhsValue, rhsValue) combination of a directed column pair,
 * and one count of distinct RHS values per LHS value. Both values are int32 counts.
 *
 * Example — dataset xyz.csv, FD candidate A -> B:
 *   A, B
 *   s, x      (row 1)
 *   s, x      (row 2)
 *   s, y      (row 3)
 *
 * Pair keys:     (A=s, B=x) -> 2,  (A=s, B=y) -> 1
 * Distinct key:  (A=s)      -> 2   — s maps to two B values, so A -> B is violated for "s"
 *
 * An update touches one pair key, and the distinct key only when that pair's count crosses
 * 0 <-> 1, so its cost does not grow with how many RHS values an LHS value has.
 */
public final class FdsKeys {

    private FdsKeys() {}

    /**
     * How many rows of lhsCol -> rhsCol have this (lhsValue, rhsValue).
     * Layout: [0x06][int32 fileId][int32 lhsColId][int32 rhsColId][int32 lhsLength][UTF-8 lhsValue][UTF-8 rhsValue]
     */
    public static byte[] pairKey(int fileId, int lhsColId, int rhsColId, String lhsValue, String rhsValue) {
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

    /**
     * How many distinct RHS values lhsValue maps to in lhsCol -> rhsCol.
     * Layout: [0x08][int32 fileId][int32 lhsColId][int32 rhsColId][UTF-8 lhsValue]
     */
    public static byte[] distinctKey(int fileId, int lhsColId, int rhsColId, String lhsValue) {
        byte[] lhsBytes = lhsValue.getBytes(StandardCharsets.UTF_8);
        return ByteBuffer.allocate(1 + 4 + 4 + 4 + lhsBytes.length)
                .put(StateKeys.FD_DISTINCT_PREFIX)
                .putInt(fileId)
                .putInt(lhsColId)
                .putInt(rhsColId)
                .put(lhsBytes)
                .array();
    }
}
