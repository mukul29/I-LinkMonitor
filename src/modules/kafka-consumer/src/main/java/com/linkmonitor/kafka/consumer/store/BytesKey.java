package com.linkmonitor.kafka.consumer.store;

import java.util.Arrays;

/**
 * A byte[] usable as a hash-map key: compared by content, and hashed once when created.
 * A HashMap asks its key for a hash on every get and put, and a byte array wrapped in a
 * ByteBuffer recomputes it over every byte each time, which dominated batches holding
 * thousands of keys.
 */
public final class BytesKey {

    private final byte[] bytes;
    private final int hash;

    public BytesKey(byte[] bytes) {
        this.bytes = bytes;
        this.hash = Arrays.hashCode(bytes);
    }

    public byte[] bytes() {
        return bytes;
    }

    @Override
    public int hashCode() {
        return hash;
    }

    @Override
    public boolean equals(Object other) {
        return other instanceof BytesKey key && hash == key.hash && Arrays.equals(bytes, key.bytes);
    }
}
