package com.linkmonitor.kafka.consumer.handler.common;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

/**
 * Binary key encoding for UCC/IND state in RocksDB.
 *
 * COUNT key   (prefix 0x01): how many rows have a given value in a given column.
 *   Layout: [0x01][int32 file_id][int32 column_id][UTF-8 value bytes]
 *
 * Violation key (prefix 0x02): how many distinct values have count > 1 for a column.
 *   Layout: [0x02][int32 file_id][int32 column_id]
 *
 * Membership key (prefix 0x03): existence of value in attribute
 *   Layout: [0x03][UTF-8 value bytes][0x00][int32 file_id][int32 column_id]
 *   (separator byte ensures value bytes do not collide with following ints)
 *
 * PairMissing key (prefix 0x04): directed pairMissing(source -> target)
 *   Layout: [0x04][int32 source_file_id][int32 source_column_id][int32 target_file_id][int32 target_column_id]
 *
 * Big-endian int32 keeps keys ordered by file_id then column_id for future range scans.
 */
public final class UccStateKeys {

    public static final byte COUNT_PREFIX = 0x01;
    public static final byte VIOLATION_PREFIX = 0x02;
    public static final byte MEMBERSHIP_PREFIX = 0x03;
    public static final byte PAIRMISSING_PREFIX = 0x04;

    private UccStateKeys() {}

    public static byte[] countKey(int fileId, int columnId, String value) {
        byte[] valueBytes = value.getBytes(StandardCharsets.UTF_8);
        return ByteBuffer.allocate(1 + 4 + 4 + valueBytes.length)
                .put(COUNT_PREFIX)
                .putInt(fileId)
                .putInt(columnId)
                .put(valueBytes)
                .array();
    }

    public static byte[] violationKey(int fileId, int columnId) {
        return ByteBuffer.allocate(1 + 4 + 4)
                .put(VIOLATION_PREFIX)
                .putInt(fileId)
                .putInt(columnId)
                .array();
    }

    public static byte[] membershipKey(String value, int fileId, int columnId) {
        byte[] valueBytes = value.getBytes(StandardCharsets.UTF_8);
        ByteBuffer buf = ByteBuffer.allocate(1 + valueBytes.length + 1 + 4 + 4);
        buf.put(MEMBERSHIP_PREFIX);
        buf.put(valueBytes);
        buf.put((byte) 0x00);
        buf.putInt(fileId);
        buf.putInt(columnId);
        return buf.array();
    }

    public static byte[] membershipPrefixForValue(String value) {
        byte[] valueBytes = value.getBytes(StandardCharsets.UTF_8);
        ByteBuffer buf = ByteBuffer.allocate(1 + valueBytes.length + 1);
        buf.put(MEMBERSHIP_PREFIX);
        buf.put(valueBytes);
        buf.put((byte) 0x00);
        return buf.array();
    }

    public static byte[] membershipUpperForValue(String value) {
        byte[] valueBytes = value.getBytes(StandardCharsets.UTF_8);
        ByteBuffer buf = ByteBuffer.allocate(1 + valueBytes.length + 1);
        buf.put(MEMBERSHIP_PREFIX);
        buf.put(valueBytes);
        buf.put((byte) 0xFF);
        return buf.array();
    }

    public static byte[] pairMissingKey(int srcFile, int srcCol, int tgtFile, int tgtCol) {
        return ByteBuffer.allocate(1 + 4 + 4 + 4 + 4)
                .put(PAIRMISSING_PREFIX)
                .putInt(srcFile)
                .putInt(srcCol)
                .putInt(tgtFile)
                .putInt(tgtCol)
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
