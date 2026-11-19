package com.linkmonitor.kafka.consumer.store;

import com.linkmonitor.kafka.consumer.handler.fds.FdsWriteContext;
import com.linkmonitor.kafka.consumer.handler.ind.IndWriteContext;

import org.rocksdb.RocksDBException;
import org.rocksdb.WriteBatch;

import java.nio.charset.StandardCharsets;
import java.nio.ByteBuffer;
import java.util.HashMap;
import java.util.List;
import java.util.function.BiConsumer;
import java.util.Map;
import java.util.function.Consumer;

/**
 * Accumulates RocksDB mutations for one poll iteration.
 * Call flush() once per batch to atomically persist state + offset,
 * then Kafka offset commit can follow safely.
 *
 * Memory caches sitting on top of the durable store:
 *  - a bounded {@link ReadCache} of recent RocksDB reads
 *  - a per-partition violations map of v: counters
 *  - a per-partition set of known attribute IDs (packed fileId+colId)
 * Handlers must mutate via {@link #put} so the read cache stays coherent with staged writes,
 * or via {@link #putUncached} for keyspaces they never read back through {@link #get}.
 *
 * Domain state that needs a batch lifetime hangs off this object rather than off a handler:
 * {@link #ind()} is created here and dies at {@link #close()}. Handlers are singletons shared
 * across every worker thread and partition (see HandlerFactory), so they cannot hold it.
 */
public final class WriteContext implements AutoCloseable {

    private final StateStore store;
    private final WriteBatch batch;
    private final ReadCache readCache;
    private final Map<Long, Integer> violations;
    private final IndWriteContext ind;
    private final FdsWriteContext fds;
    private long offset = StateStore.NO_OFFSET;

    // Transient frequency transitions recorded during processing of a single poll batch.
    // Keyed by the COUNT key bytes wrapped in a ByteBuffer for efficient lookup.
    private final Map<ByteBuffer, FrequencyTransition> transitions = new HashMap<>();

    public WriteContext(
            StateStore store,
            ReadCache readCache,
            Map<Long, Integer> violations,
            Map<Long, Integer> distinct,
            Map<AttrPair, Integer> intersection,
            Map<FdPair, Integer> fdViolations) {
        this.store = store;
        this.batch = new WriteBatch();
        this.readCache = readCache;
        this.violations = violations;
        this.ind = new IndWriteContext(this, distinct, intersection);
        this.fds = new FdsWriteContext(this, fdViolations);
    }

    public WriteContext(
            StateStore store,
            ReadCache readCache,
            Map<Long, Integer> violations,
            Map<Long, Integer> distinct,
            Map<AttrPair, Integer> intersection) {
        this(store, readCache, violations, distinct, intersection, new HashMap<>());
    }


    /** Read a key from the durable store, falling back to RocksDB on cache miss. */
    public byte[] get(byte[] key) throws RocksDBException {
        byte[] cached = readCache.get(key);
        if (cached != null) return cached == ReadCache.MISSING ? null : cached;
        byte[] value = store.get(key);
        readCache.put(key, value == null ? ReadCache.MISSING : value);
        return value;
    }

    /**
     * Reads keys straight from RocksDB, bypassing the read cache, for keyspaces that keep their
     * own view of this batch's writes (see FdsWriteContext). Writes staged in this batch are not
     * visible here until {@link #flush}.
     */
    public List<byte[]> multiGetUncached(List<byte[]> keys) throws RocksDBException {
        return store.multiGet(keys);
    }

    /** Single-key form of {@link #multiGetUncached}. */
    public byte[] getUncached(byte[] key) throws RocksDBException {
        return store.get(key);
    }

    /** Scans a key range via the backing StateStore. */
    public void scan(
            byte[] fromKey,
            byte[] toKeyExclusive,
            BiConsumer<byte[], byte[]> visitor)
            throws RocksDBException {
        store.scan(fromKey, toKeyExclusive, visitor);
    }

    public void scanKeys(byte[] fromKey, byte[] toKeyExclusive, Consumer<byte[]> visitor)
        throws RocksDBException {
        store.scanKeys(fromKey, toKeyExclusive, visitor);
    }

    /** IND-specific state and bookkeeping for this batch. */
    public IndWriteContext ind() {
        return ind;
    }

    /** FD-specific state and bookkeeping for this batch. */
    public FdsWriteContext fds() {
        return fds;
    }

    /** Record a frequency transition for a COUNT key (old->ne). */
    public void recordTransition(byte[] key, int oldCount, int newCount) {
        transitions.put(ByteBuffer.wrap(key), new FrequencyTransition(oldCount, newCount));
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
     * Stage a write without populating the read cache, for keyspaces that are never read back
     * through {@link #get}. Caching those would only evict the count keys the cache exists to
     * serve — IND stages every membership, distinct and intersection write this way, and FD
     * every write, since it reads through its own per-batch view instead.
     */
    public void putUncached(byte[] key, byte[] value) throws RocksDBException {
        batch.put(key, value);
    }

    /** Stage a delete without touching the read cache. See {@link #putUncached}. */
    public void deleteUncached(byte[] key) throws RocksDBException {
        batch.delete(key);
    }

    /**
     * In-memory view of the partition's UCC violation counters.
     * Key = {@code StateKeys.packId(fileId, colId)}. Mutating this map updates the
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
