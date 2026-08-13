package com.linkmonitor.kafka.consumer.handler;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

/**
 * Binary key encoding for IND state in RocksDB (separate namespace from UCC keys).
 *
 * Attribute registry key: [0x10][attrId...]
 * Frequency key: [0x11][attrId...][value bytes]
 * Value->attributes list: [0x12][value bytes] -> concatenated attrId entries
 * Pair missing key: [0x13][attrId A][attrId B] -> int missing count
 *
 * attrId layout: [int32 dsLen][ds bytes][int32 fileId][int32 colId]
 */
public final class IndStateKeys {

    public static final byte ATTR_PREFIX = 0x10;
    public static final byte FREQ_PREFIX = 0x11;
    public static final byte VALUE_ATTRS_PREFIX = 0x12;
    public static final byte PAIR_MISSING_PREFIX = 0x13;
    // metadata prefixes (separate from real value keys) to avoid collisions with user values
    public static final byte META_ATTR_LIST_PREFIX = 0x14; // list of all attributes
    public static final byte META_VALUE_LIST_PREFIX = 0x15; // list of all values seen globally

    private IndStateKeys() {}

    public static byte[] attrIdBytes(String datasetId, int fileId, int colId) {
        byte[] ds = datasetId.getBytes(StandardCharsets.UTF_8);
        ByteBuffer bb = ByteBuffer.allocate(4 + ds.length + 4 + 4);
        bb.putInt(ds.length);
        bb.put(ds);
        bb.putInt(fileId);
        bb.putInt(colId);
        return bb.array();
    }

    public static byte[] attrRegistryKey(String datasetId, int fileId, int colId) {
        byte[] id = attrIdBytes(datasetId, fileId, colId);
        ByteBuffer bb = ByteBuffer.allocate(1 + id.length);
        bb.put(ATTR_PREFIX);
        bb.put(id);
        return bb.array();
    }

    public static byte[] freqKey(String datasetId, int fileId, int colId, String value) {
        byte[] id = attrIdBytes(datasetId, fileId, colId);
        byte[] v = value.getBytes(StandardCharsets.UTF_8);
        ByteBuffer bb = ByteBuffer.allocate(1 + id.length + v.length);
        bb.put(FREQ_PREFIX);
        bb.put(id);
        bb.put(v);
        return bb.array();
    }

    public static byte[] valueAttrsKey(String value) {
        byte[] v = value.getBytes(StandardCharsets.UTF_8);
        ByteBuffer bb = ByteBuffer.allocate(1 + v.length);
        bb.put(VALUE_ATTRS_PREFIX);
        bb.put(v);
        return bb.array();
    }

    /** Key for storing the global attribute list (metadata), collision-safe. */
    public static byte[] attrListKey() {
        return new byte[]{META_ATTR_LIST_PREFIX};
    }

    /** Key for storing the global value list (metadata), collision-safe. */
    public static byte[] valueListKey() {
        return new byte[]{META_VALUE_LIST_PREFIX};
    }

    public static byte[] pairMissingKey(String dsA, int fA, int cA, String dsB, int fB, int cB) {
        byte[] a = attrIdBytes(dsA, fA, cA);
        byte[] b = attrIdBytes(dsB, fB, cB);
        ByteBuffer bb = ByteBuffer.allocate(1 + a.length + b.length);
        bb.put(PAIR_MISSING_PREFIX);
        bb.put(a);
        bb.put(b);
        return bb.array();
    }

    public static int decodeInt(byte[] bytes) {
        if (bytes == null || bytes.length < 4) return 0;
        return ByteBuffer.wrap(bytes).getInt();
    }

    public static byte[] encodeInt(int v) {
        return ByteBuffer.allocate(4).putInt(v).array();
    }
}
