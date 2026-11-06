package com.linkmonitor.kafka.consumer.handler.common;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

/**
 * Binary key encoding for UCC/IND state in RocksDB.
 *
 * COUNT key   (prefix 0x01): how many rows have a given value in a given column.
 *   Layout: [0x01][int64 attribute][UTF-8 value bytes]
 *
 * Violation key (prefix 0x02): how many distinct values have count > 1 for a column.
 *   Layout: [0x02][int64 attribute]
 *
 * Membership key (prefix 0x03): existence of value in attribute
 *   Layout: [0x03][UTF-8 value bytes][0x00][int64 attribute]
 *   (separator byte ensures value bytes do not collide with the following id)
 *
 * Intersection key (prefix 0x04): how many values two attributes share. Symmetric, so the
 *   two ids are sorted and the pair occupies one row.
 *   Layout: [0x04][int64 smaller attribute][int64 larger attribute]
 *
 * Distinct key (prefix 0x05): how many distinct values an attribute holds.
 *   Layout: [0x05][int64 attribute]
 *
 * FD Row key (prefix 0x06): tabular snapshot of one row keyed by its leftmost column.
 *   Only written when lhsColId < every rhsColId (i.e. this IS the leftmost column's message).
 *   Layout: [0x06][int32 fileId][int32 lhsColId][UTF-8 lhsValue]
 *   Value:  serialized pairs of [int32 rhsColId][int32 rhsValLen][UTF-8 rhsVal] ...
 *
 * FD Pair Count key (prefix 0x07): how many rows have a given (lhsValue, rhsValue) pair for (A -> B).
 *   Layout: [0x07][int32 fileId][int32 lhsColId][int32 rhsColId][int32 lhsValLen][UTF-8 lhsVal][UTF-8 rhsVal]
 *   Value:  [int32 count]
 *
 * FD Distinct Targets key (prefix 0x08): how many distinct RHS values an LHS value maps to for (A -> B).
 *   Layout: [0x08][int32 fileId][int32 lhsColId][int32 rhsColId][UTF-8 lhsValue]
 *   Value:  [int32 distinctTargetsCount]
 *
 * FD Violation key (prefix 0x09): count of violating LHS values (distinct targets > 1) for (A -> B).
 *   Layout: [0x09][int32 fileId][int32 lhsColId][int32 rhsColId]
 *   Value:  [int32 violationCount]
 *
 * An attribute is one (file_id, column_id) pair packed into a long by {@link #packId}. Written
 * big-endian, those 8 bytes are identical to the two int32s laid end to end, so keys still sort
 * by file_id then column_id and the ranges below stay scannable.
 *
 * All keyspaces share one RocksDB per partition, so the prefix constants below are the
 * allocation registry: a new keyspace takes the next free byte.
 */
public final class StateKeys {

    public static final byte COUNT_PREFIX = 0x01;
    public static final byte VIOLATION_PREFIX = 0x02;
    public static final byte MEMBERSHIP_PREFIX = 0x03;
    public static final byte INTERSECTION_PREFIX = 0x04;
    public static final byte DISTINCT_PREFIX = 0x05;
    public static final byte FD_ROW_PREFIX = 0x06;              // Bucket 1: tabular row snapshot
    public static final byte FD_PAIR_PREFIX = 0x07;             // Bucket 2: pair count (a, b)
    public static final byte FD_DISTINCT_TARGETS_PREFIX = 0x08; // distinct targets per (A=a -> B)
    public static final byte FD_VIOLATION_PREFIX = 0x09;        // violation count per (A -> B)

    private StateKeys() {}


    public static byte[] countKey(long attr, String value) {
        byte[] valueBytes = value.getBytes(StandardCharsets.UTF_8);
        return ByteBuffer.allocate(1 + 8 + valueBytes.length)
                .put(COUNT_PREFIX)
                .putLong(attr)
                .put(valueBytes)
                .array();
    }

    public static byte[] countKey(int fileId, int columnId, String value) {
        return countKey(packId(fileId, columnId), value);
    }

    public static byte[] violationKey(long attr) {
        return ByteBuffer.allocate(1 + 8)
                .put(VIOLATION_PREFIX)
                .putLong(attr)
                .array();
    }

    public static byte[] violationKey(int fileId, int columnId) {
        return violationKey(packId(fileId, columnId));
    }

    public static byte[] membershipKey(String value, long attr) {
        byte[] valueBytes = value.getBytes(StandardCharsets.UTF_8);
        return ByteBuffer.allocate(1 + valueBytes.length + 1 + 8)
                .put(MEMBERSHIP_PREFIX)
                .put(valueBytes)
                .put((byte) 0x00)
                .putLong(attr)
                .array();
    }

    /** Inclusive lower bound of the range holding every attribute that contains {@code value}. */
    public static byte[] membershipPrefixForValue(String value) {
        byte[] valueBytes = value.getBytes(StandardCharsets.UTF_8);
        return ByteBuffer.allocate(1 + valueBytes.length + 1)
                .put(MEMBERSHIP_PREFIX)
                .put(valueBytes)
                .put((byte) 0x00)
                .array();
    }

    /**
     * Exclusive upper bound of that range: the separator byte incremented.
     *
     * Only keys carrying exactly this value sort below it — any longer value's next byte
     * necessarily exceeds the separator, placing it at or above the bound.
     */
    public static byte[] membershipUpperForValue(String value) {
        byte[] valueBytes = value.getBytes(StandardCharsets.UTF_8);
        return ByteBuffer.allocate(1 + valueBytes.length + 1)
                .put(MEMBERSHIP_PREFIX)
                .put(valueBytes)
                .put((byte) 0x01)
                .array();
    }

    /**
     * The attribute carried by a membership key. Reads the trailing 8 bytes rather than
     * seeking the separator, so the value's own bytes never need interpreting.
     */
    public static long unpackMembershipAttr(byte[] membershipKey) {
        return ByteBuffer.wrap(membershipKey, membershipKey.length - 8, 8).getLong();
    }

    /**
     * Key for |A n B|, the count of values two attributes share.
     *
     * Sharing is symmetric, so one row serves both directions. {@code smaller} and
     * {@code larger} are the two attributes sorted by packed id, which is what makes the
     * key canonical — the same pair always lands on the same row whichever order the
     * caller saw them in. {@link com.linkmonitor.kafka.consumer.store.AttrPair} does the
     * sorting; passing unsorted ids here would split one pair across two rows.
     */
    public static byte[] intersectionKey(long smaller, long larger) {
        return ByteBuffer.allocate(1 + 8 + 8)
                .put(INTERSECTION_PREFIX)
                .putLong(smaller)
                .putLong(larger)
                .array();
    }

    /** Key for the number of distinct values an attribute holds. */
    public static byte[] distinctKey(long attr) {
        return ByteBuffer.allocate(1 + 8)
                .put(DISTINCT_PREFIX)
                .putLong(attr)
                .array();
    }

    public static int decodeInt(byte[] bytes) {
        if (bytes == null || bytes.length < 4) return 0;
        return ByteBuffer.wrap(bytes).getInt();
    }

    public static byte[] encodeInt(int value) {
        return ByteBuffer.allocate(4).putInt(value).array();
    }

    /** Packs (fileId, colId) into a single long for use as a primitive-friendly map key. */
    public static long packId(int fileId, int colId) {
        return ((long) fileId << 32) | (colId & 0xFFFFFFFFL);
    }

    public static int unpackFileId(long packed) {
        return (int) (packed >>> 32);
    }

    public static int unpackColumnId(long packed) {
        return (int) (packed & 0xFFFFFFFFL);
    }
}
