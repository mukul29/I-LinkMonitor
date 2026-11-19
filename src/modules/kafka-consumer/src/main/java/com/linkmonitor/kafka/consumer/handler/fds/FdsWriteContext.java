package com.linkmonitor.kafka.consumer.handler.fds;

import com.linkmonitor.kafka.consumer.store.BytesKey;
import com.linkmonitor.kafka.consumer.store.WriteContext;
import com.linkmonitor.kafka.consumer.store.FdPair;
import com.linkmonitor.kafka.consumer.handler.common.StateKeys;

import org.rocksdb.RocksDBException;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * FD-specific helper that wraps a {@link WriteContext}. For a directed column pair
 * (lhsColId -> rhsColId) it keeps, in RocksDB:
 *
 *   - a pair count: how many rows have a given (lhsValue, rhsValue), and
 *   - a distinct count: how many different rhsValues a given lhsValue currently has.
 *
 * A pair count crossing 0 <-> 1 means an lhsValue gained or lost an rhsValue, which moves the
 * distinct count; the distinct count crossing 1 <-> 2 means the lhsValue started or stopped
 * violating the FD, which moves the pair's violation count. Every update reads and writes at
 * most two small keys, however many rhsValues an lhsValue has. See {@link FdsKeys}.
 *
 * Counts are read and written through this batch's own map instead of the shared read cache.
 * {@link #prefetch} loads every key a poll will touch with one RocksDB multiGet; updates then
 * read and write the map, and also stage each write into the batch for flush(). A key that
 * wasn't prefetched is read from RocksDB on first use; anything this batch has already written
 * is in the map, so that read is never stale. The map lives exactly as long as the batch.
 */
public final class FdsWriteContext {

    private final WriteContext ctx;
    private final Map<FdPair, Integer> violations;
    // Current count of every FD key this batch has read or written; 0 for keys that don't exist.
    private Map<BytesKey, Integer> counts = new HashMap<>();

    public FdsWriteContext(WriteContext ctx, Map<FdPair, Integer> violations) {
        this.ctx = ctx;
        this.violations = violations != null ? violations : new HashMap<>();
    }

    /** Loads the counts of {@code keys} with one RocksDB call, skipping keys already known. */
    public void prefetch(List<byte[]> keys) throws RocksDBException {
        if (counts.isEmpty()) {
            // Sized for every key up front, so the map never has to grow and rehash.
            counts = HashMap.newHashMap(keys.size());
        }

        Map<BytesKey, byte[]> toLoad = LinkedHashMap.newLinkedHashMap(keys.size());
        for (byte[] key : keys) {
            BytesKey wrapped = new BytesKey(key);
            if (!counts.containsKey(wrapped)) {
                toLoad.putIfAbsent(wrapped, key);
            }
        }
        if (toLoad.isEmpty()) return;

        List<BytesKey> loadKeys = new ArrayList<>(toLoad.keySet());
        List<byte[]> values = ctx.multiGetUncached(new ArrayList<>(toLoad.values()));
        for (int i = 0; i < loadKeys.size(); i++) {
            counts.put(loadKeys.get(i), StateKeys.decodeInt(values.get(i)));
        }
    }

    /**
     * Records an insert for one directed pair (lhsColId -> rhsColId). A pair count of 0 means
     * this row is the first with this (lhsValue, rhsValue).
     */
    public void recordInsert(int fileId, int lhsColId, int rhsColId,
                             String lhsValue, String rhsValue) throws RocksDBException {
        BytesKey pairKey = new BytesKey(FdsKeys.pairKey(fileId, lhsColId, rhsColId, lhsValue, rhsValue));
        int count = count(pairKey);
        setCount(pairKey, count + 1);

        if (count == 0) {
            adjustDistinct(fileId, lhsColId, rhsColId, lhsValue, +1);
        }
    }

    /**
     * Records a delete for one directed pair (lhsColId -> rhsColId). Removing the last row with
     * this (lhsValue, rhsValue) deletes the pair key.
     */
    public void recordDelete(int fileId, int lhsColId, int rhsColId,
                             String lhsValue, String rhsValue) throws RocksDBException {
        BytesKey pairKey = new BytesKey(FdsKeys.pairKey(fileId, lhsColId, rhsColId, lhsValue, rhsValue));
        int count = count(pairKey);
        if (count == 0) {
            // This combination was never recorded — nothing to remove.
            return;
        }

        setCount(pairKey, count - 1);
        if (count == 1) {
            adjustDistinct(fileId, lhsColId, rhsColId, lhsValue, -1);
        }
    }

    /** Moves lhsValue's distinct rhsValue count; crossing 1 <-> 2 changes whether it violates. */
    private void adjustDistinct(int fileId, int lhsColId, int rhsColId, String lhsValue, int delta)
            throws RocksDBException {
        BytesKey distinctKey = new BytesKey(FdsKeys.distinctKey(fileId, lhsColId, rhsColId, lhsValue));
        int before = count(distinctKey);
        int after = Math.max(0, before + delta);
        setCount(distinctKey, after);
        updateViolationCount(fileId, lhsColId, rhsColId, before > 1, after > 1);
    }

    /** The key's count, read from RocksDB the first time a key that wasn't prefetched is used. */
    private int count(BytesKey key) throws RocksDBException {
        Integer known = counts.get(key);
        if (known != null) return known;
        int stored = StateKeys.decodeInt(ctx.getUncached(key.bytes()));
        counts.put(key, stored);
        return stored;
    }

    /** Updates the map and stages the write; a count of 0 deletes the key. */
    private void setCount(BytesKey key, int value) throws RocksDBException {
        counts.put(key, value);
        if (value == 0) {
            ctx.deleteUncached(key.bytes());
        } else {
            ctx.putUncached(key.bytes(), StateKeys.encodeInt(value));
        }
    }

    private void updateViolationCount(int fileId, int lhsColId, int rhsColId,
                                      boolean wasViolated, boolean isViolated)
            throws RocksDBException {
        if (wasViolated == isViolated) return;
        FdPair pair = new FdPair(fileId, lhsColId, rhsColId);
        int updated = Math.max(0, violations.getOrDefault(pair, 0) + (isViolated ? 1 : -1));
        violations.put(pair, updated);
        // Only read back by the startup scan in PartitionStateLoader, never through get().
        ctx.putUncached(StateKeys.fdViolationKey(fileId, lhsColId, rhsColId), StateKeys.encodeInt(updated));
    }
}
