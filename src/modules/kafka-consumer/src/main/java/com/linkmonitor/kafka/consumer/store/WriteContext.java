package com.linkmonitor.kafka.consumer.store;

import org.rocksdb.RocksDBException;
import org.rocksdb.WriteBatch;

import java.nio.charset.StandardCharsets;
import java.util.Map;

/**
 * Accumulates RocksDB mutations for one poll iteration.
 * Call flush() once per batch to atomically persist state + offset,
 * then Kafka offset commit can follow safely.
 *
 * Two memory caches sit on top of the durable store, both owned by the Consumer
 * and shared across batches:
 *  - a bounded {@link ReadCache} of recent RocksDB reads
 *  - a per-partition violations map of v: counters
 * Handlers must mutate via {@link #put} so the read cache stays coherent with staged writes.
 */
public final class WriteContext implements AutoCloseable {

    private final StateStore store;
    private final WriteBatch batch;
    private final ReadCache readCache;
    private final Map<Long, Integer> violations;
    private long offset = StateStore.NO_OFFSET;

    public WriteContext(StateStore store, ReadCache readCache, Map<Long, Integer> violations) {
        this.store = store;
        this.batch = new WriteBatch();
        this.readCache = readCache;
        this.violations = violations;
    }

    /** Read a key from the durable store, falling back to RocksDB on cache miss. */
    public byte[] get(byte[] key) throws RocksDBException {
        byte[] cached = readCache.get(key);
        if (cached != null) return cached == ReadCache.MISSING ? null : cached;
        byte[] value = store.get(key);
        readCache.put(key, value == null ? ReadCache.MISSING : value);
        return value;
    }

    /** Stage a write into the batch and keep the read cache coherent. */
    public void put(byte[] key, byte[] value) throws RocksDBException {
        batch.put(key, value);
        readCache.put(key, value);
    }

    /**
     * In-memory view of the partition's UCC violation counters.
     * Key = {@code UccStateKeys.packId(fileId, colId)}. Mutating this map updates the
     * cache only — the handler is responsible for also calling {@link #put} with the
     * encoded v: key/value so RocksDB sees the change at flush time.
     */
    public Map<Long, Integer> violations() {
        return violations;
    }

    public void setOffset(long offset) {
        this.offset = offset;
    }

    /** Atomically writes all batched mutations + the offset to RocksDB, then clears the batch. */
    public void flush() throws RocksDBException {
        if (offset != StateStore.NO_OFFSET) {
            batch.put(StateStore.offsetKey(),
                    Long.toString(offset).getBytes(StandardCharsets.UTF_8));
        }
        store.write(batch);
        batch.clear();
    }

    @Override
    public void close() {
        batch.close();
    }
}
