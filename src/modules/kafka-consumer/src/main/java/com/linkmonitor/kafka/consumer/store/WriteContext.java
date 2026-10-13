package com.linkmonitor.kafka.consumer.store;

import org.rocksdb.RocksDBException;
import org.rocksdb.WriteBatch;

import java.nio.charset.StandardCharsets;
import java.nio.ByteBuffer;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Set;
import java.util.function.BiConsumer;
import java.util.Map;

/**
 * Accumulates RocksDB mutations for one poll iteration.
 * Call flush() once per batch to atomically persist state + offset,
 * then Kafka offset commit can follow safely.
 *
 * Memory caches sitting on top of the durable store:
 *  - a bounded {@link ReadCache} of recent RocksDB reads
 *  - a per-partition violations map of v: counters
 *  - a per-partition set of known attribute IDs (packed fileId+colId)
 * Handlers must mutate via {@link #put} so the read cache stays coherent with staged writes.
 */
public final class WriteContext implements AutoCloseable {

    private final StateStore store;
    private final WriteBatch batch;
    private final ReadCache readCache;
    private final Map<Long, Integer> violations;
    private final Map<PairRef, Integer> pairMissing;
    private final Set<Long> knownAttributes;
    private long offset = StateStore.NO_OFFSET;

    // Transient frequency transitions recorded during processing of a single poll batch.
    // Keyed by the COUNT key bytes wrapped in a ByteBuffer for efficient lookup.
    private final Map<ByteBuffer, FrequencyTransition> transitions = new HashMap<>();

    public WriteContext(
            StateStore store,
            ReadCache readCache,
            Map<Long, Integer> violations,
            Map<PairRef, Integer> pairMissing) {
        this.store = store;
        this.batch = new WriteBatch();
        this.readCache = readCache;
        this.violations = violations;
        this.pairMissing = pairMissing;
        this.knownAttributes = new HashSet<>();
        if (violations != null) {
            this.knownAttributes.addAll(violations.keySet());
        }
    }

    /** Register an attribute (fileId, colId) as known in this partition. */
    public void registerAttribute(long packedId) {
        knownAttributes.add(packedId);
    }

    /** Set of known packed (fileId, colId) attribute IDs seen by this partition. */
    public Set<Long> knownAttributes() {
        return knownAttributes;
    }

    /** Read a key from the durable store, falling back to RocksDB on cache miss. */
    public byte[] get(byte[] key) throws RocksDBException {
        byte[] cached = readCache.get(key);
        if (cached != null) return cached == ReadCache.MISSING ? null : cached;
        byte[] value = store.get(key);
        readCache.put(key, value == null ? ReadCache.MISSING : value);
        return value;
    }

    /** Scans a key range via the backing StateStore. */
    public void scan(
            byte[] fromKey,
            byte[] toKeyExclusive,
            BiConsumer<byte[], byte[]> visitor)
            throws RocksDBException {
        store.scan(fromKey, toKeyExclusive, visitor);
    }

    /** In-memory view of the partition's IND pairMissing counters. */
    public Map<PairRef, Integer> pairMissing() {
        return pairMissing;
    }

    /** Record a frequency transition for a COUNT key (old->ne). */
    public void recordTransition(byte[] key, int oldCount, int ne) {
        transitions.put(ByteBuffer.wrap(key), new FrequencyTransition(oldCount, ne));
    }

    /** Get the recorded frequency transition for a COUNT key, or null if none. */
    public FrequencyTransition getTransition(byte[] key) {
        return transitions.get(ByteBuffer.wrap(key));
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

    /** Delete a key from the batch and mark cache as missing. */
    public void delete(byte[] key) throws RocksDBException {
        batch.delete(key);
        readCache.put(key, ReadCache.MISSING);
    }

    @Override
    public void close() {
        batch.close();
    }
}
