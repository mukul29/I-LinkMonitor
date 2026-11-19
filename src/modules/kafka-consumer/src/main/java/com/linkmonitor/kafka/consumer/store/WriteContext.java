package com.linkmonitor.kafka.consumer.store;

import com.linkmonitor.kafka.consumer.handler.common.FrequencyWriteContext;
import com.linkmonitor.kafka.consumer.handler.fds.FdsWriteContext;
import com.linkmonitor.kafka.consumer.handler.ind.IndWriteContext;

import org.rocksdb.RocksDBException;
import org.rocksdb.WriteBatch;

import java.nio.charset.StandardCharsets;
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
 * Reads go straight to RocksDB, which doesn't see this batch's staged writes until flush(), so
 * each keyspace read back within a batch keeps its own view of them: value counts in
 * {@link #frequencies()}, FD state in {@link #fds()}, IND membership in {@link #ind()}. The UCC
 * v: counters live in the per-partition violations map.
 *
 * Domain state that needs a batch lifetime hangs off this object rather than off a handler:
 * {@link #frequencies()}, {@link #ind()} and {@link #fds()} are created here and die at
 * {@link #close()}. Handlers are singletons shared across every worker thread and partition
 * (see HandlerFactory), so they cannot hold it.
 */
public final class WriteContext implements AutoCloseable {

    private final StateStore store;
    private final WriteBatch batch;
    private final Map<Long, Integer> violations;
    private final FrequencyWriteContext frequencies;
    private final IndWriteContext ind;
    private final FdsWriteContext fds;
    private long offset = StateStore.NO_OFFSET;

    public WriteContext(
            StateStore store,
            Map<Long, Integer> violations,
            Map<Long, Integer> distinct,
            Map<AttrPair, Integer> intersection,
            Map<FdPair, Integer> fdViolations) {
        this.store = store;
        this.batch = new WriteBatch();
        this.violations = violations;
        this.frequencies = new FrequencyWriteContext(this);
        this.ind = new IndWriteContext(this, distinct, intersection);
        this.fds = new FdsWriteContext(this, fdViolations);
    }

    public WriteContext(
            StateStore store,
            Map<Long, Integer> violations,
            Map<Long, Integer> distinct,
            Map<AttrPair, Integer> intersection) {
        this(store, violations, distinct, intersection, new HashMap<>());
    }

    /** Reads a key from RocksDB. Writes staged in this batch are not visible until {@link #flush}. */
    public byte[] get(byte[] key) throws RocksDBException {
        return store.get(key);
    }

    /** Many-key form of {@link #get}, in one RocksDB call; values come back in the keys' order. */
    public List<byte[]> multiGet(List<byte[]> keys) throws RocksDBException {
        return store.multiGet(keys);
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

    /** The value counts UCC and IND share, for this batch. */
    public FrequencyWriteContext frequencies() {
        return frequencies;
    }

    /** IND-specific state and bookkeeping for this batch. */
    public IndWriteContext ind() {
        return ind;
    }

    /** FD-specific state and bookkeeping for this batch. */
    public FdsWriteContext fds() {
        return fds;
    }

    /** Stages a write into the batch. */
    public void put(byte[] key, byte[] value) throws RocksDBException {
        batch.put(key, value);
    }

    /** Stages a delete into the batch. */
    public void delete(byte[] key) throws RocksDBException {
        batch.delete(key);
    }

    /**
     * In-memory view of the partition's UCC violation counters.
     * Key = {@code StateKeys.packId(fileId, colId)}. Mutating this map updates memory only —
     * the handler is responsible for also calling {@link #put} with the encoded v: key/value
     * so RocksDB sees the change at flush time.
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
