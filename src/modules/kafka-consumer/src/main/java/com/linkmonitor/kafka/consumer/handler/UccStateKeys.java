package com.linkmonitor.kafka.consumer.handler;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

/**
 * Binary key encoding for UCC state in RocksDB.
 *
 * Count key   (prefix 0x01): how many rows have a given value in a given column.
 *   Layout: [0x01][int32 file_id][int32 column_id][UTF-8 value bytes]
 *
 * Violation key (prefix 0x02): how many distinct values have count > 1 for a column.
 *   Layout: [0x02][int32 file_id][int32 column_id]
 *
 * Big-endian int32 keeps keys ordered by file_id then column_id for future range scans.
 */
public final class UccStateKeys {

    public static final byte COUNT_PREFIX = 0x01;
    public static final byte VIOLATION_PREFIX = 0x02;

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
}
