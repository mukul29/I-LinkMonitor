package com.linkmonitor.kafka.consumer.util;

public final class AttributeIdUtils {

    private AttributeIdUtils() {
    }

    public static long pack(int fileId, int columnId) {
        return ((long) fileId << 32) | (columnId & 0xFFFFFFFFL);
    }

    public static int unpackFileId(long packed) {
        return (int) (packed >>> 32);
    }

    public static int unpackColumnId(long packed) {
        return (int) (packed & 0xFFFFFFFFL);
    }
}