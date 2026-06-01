package com.linkmonitor.kafka.consumer.store;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;

import java.nio.ByteBuffer;

/**
 * Bounded W-TinyLFU cache of RocksDB reads, owned per-partition by the Consumer and
 * shared across batches. Caffeine's admission filter resists scan-pollution from
 * high-cardinality columns, so the hot low-cardinality entries that drive UCC
 * violation tracking stay resident.
 *
 * {@link #MISSING} is cached for keys known to be absent in the store so repeat
 * lookups don't re-hit RocksDB.
 */
public final class ReadCache {

    static final byte[] MISSING = new byte[0];

    private final Cache<ByteBuffer, byte[]> entries;

    public ReadCache(long maxEntries) {
        this.entries = Caffeine.newBuilder()
                .maximumSize(maxEntries)
                .build();
    }

    public byte[] get(byte[] key) {
        return entries.getIfPresent(ByteBuffer.wrap(key));
    }

    public void put(byte[] key, byte[] value) {
        entries.put(ByteBuffer.wrap(key), value);
    }
}
