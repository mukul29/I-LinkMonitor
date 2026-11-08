package com.linkmonitor.kafka.consumer.handler.fds;

import com.linkmonitor.kafka.consumer.store.WriteContext;
import com.linkmonitor.kafka.consumer.store.FdPair;
import com.linkmonitor.kafka.consumer.handler.common.StateKeys;

import org.rocksdb.RocksDBException;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.HashMap;

/**
 * FD-specific helper that wraps a {@link WriteContext} and provides read/write
 * operations for the single FD co-occurrence RocksDB bucket (prefix 0x06).
 *
 * For each directed pair (lhsColId -> rhsColId) and each lhsValue, we store
 * a map of { rhsValue -> count }. This naturally supports:
 *
 *   - Insert: increment count for the rhsValue (+1)
 *   - Delete: decrement count for the rhsValue (-1), remove if count <= 0,
 *             delete the whole key if the map becomes empty
 *   - FD check: if the map has more than 1 entry, the FD is violated for that lhsValue
 */
public final class FdsWriteContext {

    private final WriteContext ctx;
    private final Map<FdPair, Integer> violations;

    public FdsWriteContext(WriteContext ctx, Map<FdPair, Integer> violations) {
        this.ctx = ctx;
        this.violations = violations != null ? violations : new HashMap<>();
    }

    // -------------------------------------------------------------------------
    // Insert — called when isDelete == false
    // -------------------------------------------------------------------------

    /**
     * Records an insert for one directed pair (lhsColId -> rhsColId).
     *
     * Increments the count of rhsValue in the stored map for this (fileId, lhsColId,
     * rhsColId, lhsValue). If no map exists yet, creates one with { rhsValue: 1 }.
     *
     * Example: for row A=s, B=x → key [file, A, B, "s"], map goes from
     *   {}          to { "x": 1 }     (first row)
     *   { "x": 1 }  to { "x": 2 }     (second row with same B value)
     *   { "x": 2 }  to { "x": 2, "y": 1 }  (third row with different B value → violation!)
     */
    public void recordInsert(int fileId, int lhsColId, int rhsColId,
                             String lhsValue, String rhsValue) throws RocksDBException {

        byte[] key = FdsKeys.fdKey(fileId, lhsColId, rhsColId, lhsValue);
        byte[] existing = ctx.get(key);

        Map<String, Integer> countMap;
        if (existing == null) {
            // First time seeing this (lhsValue) for this directed pair
            countMap = new LinkedHashMap<>();
        } else {
            countMap = FdsKeys.decodeCountMap(existing);
        }

        boolean wasViolated = countMap.size() > 1;
        countMap.merge(rhsValue, 1, Integer::sum);

        ctx.put(key, FdsKeys.encodeCountMap(countMap));
        updateViolationCount(fileId, lhsColId, rhsColId, wasViolated, countMap.size() > 1);
    }

    // -------------------------------------------------------------------------
    // Delete — called when isDelete == true
    // -------------------------------------------------------------------------

    /**
     * Records a delete for one directed pair (lhsColId -> rhsColId).
     *
     * Decrements the count of rhsValue. If the count drops to 0 or below, the
     * rhsValue entry is removed from the map. If the map becomes completely
     * empty, the entire RocksDB key is deleted.
     */
    public void recordDelete(int fileId, int lhsColId, int rhsColId, String lhsValue, String rhsValue) throws RocksDBException {

        byte[] key = FdsKeys.fdKey(fileId, lhsColId, rhsColId, lhsValue);
        byte[] existing = ctx.get(key);

        if (existing == null) {
            // Nothing to delete — this pair was never seen
            return;
        }

        Map<String, Integer> countMap = FdsKeys.decodeCountMap(existing); // countMap = { "x": 3, "y": 1 }
        boolean wasViolated = countMap.size() > 1;

        Integer currentCount = countMap.get(rhsValue);
        if (currentCount == null) {
            // This rhsValue was never recorded — nothing to decrement
            return;
        }

        int newCount = currentCount - 1;
        if (newCount <= 0) {
            countMap.remove(rhsValue);
        } else {
            countMap.put(rhsValue, newCount);
        }

        if (countMap.isEmpty()) {
            ctx.delete(key);
        } else {
            ctx.put(key, FdsKeys.encodeCountMap(countMap));
        }
        updateViolationCount(fileId, lhsColId, rhsColId, wasViolated, countMap.size() > 1);
    }

    private void updateViolationCount(int fileId, int lhsColId, int rhsColId,
                                      boolean wasViolated, boolean isViolated)
            throws RocksDBException {
        if (wasViolated == isViolated) return;
        FdPair pair = new FdPair(fileId, lhsColId, rhsColId);
        int updated = Math.max(0, violations.getOrDefault(pair, 0) + (isViolated ? 1 : -1));
        violations.put(pair, updated);
        ctx.put(StateKeys.fdViolationKey(fileId, lhsColId, rhsColId), StateKeys.encodeInt(updated));
    }

    // -------------------------------------------------------------------------
    // Query — check FD status
    // -------------------------------------------------------------------------

    /**
     * Returns the stored count map { rhsValue -> count } for a directed pair, or null
     * if the pair has never been seen for this lhsValue.
     */
    public Map<String, Integer> getCountMap(int fileId, int lhsColId, int rhsColId,
                                            String lhsValue) throws RocksDBException {
        byte[] raw = ctx.get(FdsKeys.fdKey(fileId, lhsColId, rhsColId, lhsValue));
        return raw == null ? null : FdsKeys.decodeCountMap(raw);
    }

    /**
     * Checks if the FD (lhsColId -> rhsColId) is violated for a specific lhsValue.
     *
     * A violation means the lhsValue maps to more than one distinct rhsValue
     * (i.e. the count map has more than 1 entry with count > 0).
     *
     * Returns true if violated, false if valid or never seen.
     */
    public boolean isViolated(int fileId, int lhsColId, int rhsColId,
                              String lhsValue) throws RocksDBException {
        Map<String, Integer> countMap = getCountMap(fileId, lhsColId, rhsColId, lhsValue);
        return countMap != null && countMap.size() > 1;
    }
}