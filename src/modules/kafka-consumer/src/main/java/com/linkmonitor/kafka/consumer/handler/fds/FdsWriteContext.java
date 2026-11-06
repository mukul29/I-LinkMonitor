package com.linkmonitor.kafka.consumer.handler.fds;

import com.linkmonitor.kafka.consumer.handler.common.StateKeys;
import com.linkmonitor.kafka.consumer.store.WriteContext;
import org.rocksdb.RocksDBException;

import java.util.Map;

/**
 * FD-specific helper that wraps a {@link WriteContext} and provides clean read/write
 * operations for the FD RocksDB buckets and real-time validation tracking.
 *
 * Bucket 1 (FD_ROW, prefix 0x06) — tabular row snapshot:
 *   Stores the full row under the leftmost column's perspective.
 *   Key: (fileId, lhsColId, lhsValue)
 *   Value: { rhsColId -> rhsValue, ... }
 *
 * Bucket 2 — Real-Time FD Validation Logic:
 *   Tracks pair counts, distinct targets, and boundary crossings:
 *   - pair_count(a, b) in RocksDB (prefix 0x07)
 *   - distinct_targets(a) in RocksDB (prefix 0x08)
 *   - violations(A -> B) in RocksDB (prefix 0x09)
 */
public final class FdsWriteContext {

    private final WriteContext ctx;

    public FdsWriteContext(WriteContext ctx) {
        this.ctx = ctx;
    }

    // -------------------------------------------------------------------------
    // Bucket 1 — FD Row Store
    // -------------------------------------------------------------------------

    /**
     * Writes (or overwrites) the row snapshot for (fileId, lhsColId, lhsValue).
     * Only called when lhsColId is the leftmost column in the message.
     */
    public void putRow(int fileId, int lhsColId, String lhsValue,
                       Map<Integer, String> rhsColumns) throws RocksDBException {
        byte[] key   = FdsKeys.fdRowKey(fileId, lhsColId, lhsValue);
        byte[] value = FdsKeys.encodeFdRowValue(rhsColumns);
        ctx.put(key, value);
    }

    /**
     * Reads the stored rhs map for (fileId, lhsColId, lhsValue), or null if not found.
     */
    public Map<Integer, String> getRow(int fileId, int lhsColId,
                                       String lhsValue) throws RocksDBException {
        byte[] raw = ctx.get(FdsKeys.fdRowKey(fileId, lhsColId, lhsValue));
        return raw == null ? null : FdsKeys.decodeFdRowValue(raw);
    }

    /**
     * Deletes the row snapshot for (fileId, lhsColId, lhsValue).
     */
    public void deleteRow(int fileId, int lhsColId, String lhsValue) throws RocksDBException {
        ctx.delete(FdsKeys.fdRowKey(fileId, lhsColId, lhsValue));
    }

    // -------------------------------------------------------------------------
    // Bucket 2 — FD Real-Time Validation Logic
    // -------------------------------------------------------------------------

    /**
     * Reads the pair count for (a, b) under directed pair (lhsColId -> rhsColId).
     * Returns 0 if never seen.
     */
    public int getPairCount(int fileId, int lhsColId, int rhsColId,
                            String lhsValue, String rhsValue) throws RocksDBException {
        byte[] key = FdsKeys.fdPairCountKey(fileId, lhsColId, rhsColId, lhsValue, rhsValue);
        return StateKeys.decodeInt(ctx.get(key));
    }

    /**
     * Writes or deletes the pair count for (a, b) under directed pair (lhsColId -> rhsColId).
     */
    public void putPairCount(int fileId, int lhsColId, int rhsColId,
                             String lhsValue, String rhsValue, int count) throws RocksDBException {
        byte[] key = FdsKeys.fdPairCountKey(fileId, lhsColId, rhsColId, lhsValue, rhsValue);
        if (count <= 0) {
            ctx.delete(key);
        } else {
            ctx.put(key, StateKeys.encodeInt(count));
        }
    }

    /**
     * Reads the distinct targets count for an LHS value under (lhsColId -> rhsColId).
     * Returns 0 if never seen.
     */
    public int getDistinctTargets(int fileId, int lhsColId, int rhsColId,
                                  String lhsValue) throws RocksDBException {
        byte[] key = FdsKeys.fdDistinctTargetsKey(fileId, lhsColId, rhsColId, lhsValue);
        return StateKeys.decodeInt(ctx.get(key));
    }

    /**
     * Writes or deletes the distinct targets count for an LHS value under (lhsColId -> rhsColId).
     */
    public void putDistinctTargets(int fileId, int lhsColId, int rhsColId,
                                   String lhsValue, int count) throws RocksDBException {
        byte[] key = FdsKeys.fdDistinctTargetsKey(fileId, lhsColId, rhsColId, lhsValue);
        if (count <= 0) {
            ctx.delete(key);
        } else {
            ctx.put(key, StateKeys.encodeInt(count));
        }
    }

    /**
     * Reads the overall violation count for the directed FD (lhsColId -> rhsColId).
     * Returns 0 if valid (no violations).
     */
    public int getViolationCount(int fileId, int lhsColId, int rhsColId) throws RocksDBException {
        byte[] key = FdsKeys.fdViolationKey(fileId, lhsColId, rhsColId);
        return StateKeys.decodeInt(ctx.get(key));
    }

    /**
     * Writes or deletes the violation count for (lhsColId -> rhsColId).
     */
    public void putViolationCount(int fileId, int lhsColId, int rhsColId,
                                  int count) throws RocksDBException {
        byte[] key = FdsKeys.fdViolationKey(fileId, lhsColId, rhsColId);
        if (count <= 0) {
            ctx.delete(key);
        } else {
            ctx.put(key, StateKeys.encodeInt(count));
        }
    }

    /**
     * Adjusts the overall violation count for (lhsColId -> rhsColId) by delta (+1 or -1).
     */
    public void adjustViolations(int fileId, int lhsColId, int rhsColId, int delta) throws RocksDBException {
        int oldViolations = getViolationCount(fileId, lhsColId, rhsColId);
        int newViolations = Math.max(0, oldViolations + delta);
        putViolationCount(fileId, lhsColId, rhsColId, newViolations);
    }

    /**
     * Returns whether the functional dependency A -> B (lhsColId -> rhsColId) is valid.
     * Valid when violations == 0.
     */
    public boolean isFdValid(int fileId, int lhsColId, int rhsColId) throws RocksDBException {
        return getViolationCount(fileId, lhsColId, rhsColId) == 0;
    }

    /**
     * Reads the violation status for a specific (lhsColId -> rhsColId, lhsValue).
     * Returns 0 if <= 1 target (valid for this lhsValue),
     * or (distinct_targets - 1) if > 1 target (violating).
     * Returns -1 if the LHS value has never been seen.
     */
    public int getViolationCount(int fileId, int lhsColId, int rhsColId,
                                 String lhsValue) throws RocksDBException {
        int targets = getDistinctTargets(fileId, lhsColId, rhsColId, lhsValue);
        if (targets == 0) return -1;
        return Math.max(0, targets - 1);
    }

    /**
     * Updates FD validation state for an incoming event (A = lhsColId, a = lhsValue, B = rhsColId, b = rhsValue, delta = ±1).
     *
     * Flowchart Implementation:
     * 1. Update Pair Count in RocksDB: pair_count(a, b) += delta
     * 2. CheckPair: Did pair (a, b) enter or leave?
     *    - Neither (e.g., count 1 <-> 2): Duplicate row or non-last delete -> NoOp (FD status unchanged).
     *    - Entered (count was 0 -> now 1):
     *        distinct_targets(a) += 1
     *        Did distinct targets cross 1 -> 2?
     *          YES -> violations(A -> B) += 1 (Violation Added)
     *          NO  -> no violation change
     *    - Left (count was 1 -> now 0):
     *        distinct_targets(a) -= 1
     *        Did distinct targets cross 2 -> 1?
     *          YES -> violations(A -> B) -= 1 (Violation Removed)
     *          NO  -> no violation change
     */
    public void updatePair(int fileId, int lhsColId, int rhsColId,
                           String lhsValue, String rhsValue, int delta) throws RocksDBException {
        if (delta == 0) return;

        // 1. Update Pair Count in RocksDB: pair_count(a, b) += delta
        int oldPairCount = getPairCount(fileId, lhsColId, rhsColId, lhsValue, rhsValue);
        int newPairCount = Math.max(0, oldPairCount + delta);
        putPairCount(fileId, lhsColId, rhsColId, lhsValue, rhsValue, newPairCount);

        // CheckPair: Did pair (a, b) enter or leave?
        boolean entered = (oldPairCount == 0 && newPairCount > 0);
        boolean left    = (oldPairCount > 0 && newPairCount == 0);

        if (!entered && !left) {
            // Neither (e.g., count 1 <-> 2): duplicate row or non-last delete
            // No change to targets, FD status unchanged
            return;
        }

        if (entered) {
            // Entrance Path: distinct_targets(a) += 1
            int oldDistinct = getDistinctTargets(fileId, lhsColId, rhsColId, lhsValue);
            int newDistinct = oldDistinct + 1;
            putDistinctTargets(fileId, lhsColId, rhsColId, lhsValue, newDistinct);

            // Did distinct targets cross 1 -> 2?
            if (oldDistinct == 1 && newDistinct == 2) {
                // Conflict created! violations(A -> B) += 1
                adjustViolations(fileId, lhsColId, rhsColId, +1);
            }
        } else {
            // Exit Path: distinct_targets(a) -= 1
            int oldDistinct = getDistinctTargets(fileId, lhsColId, rhsColId, lhsValue);
            int newDistinct = Math.max(0, oldDistinct - 1);
            putDistinctTargets(fileId, lhsColId, rhsColId, lhsValue, newDistinct);

            // Did distinct targets cross 2 -> 1?
            if (oldDistinct == 2 && newDistinct == 1) {
                // Conflict resolved! violations(A -> B) -= 1
                adjustViolations(fileId, lhsColId, rhsColId, -1);
            }
        }
    }

    /**
     * Overload for insert event (delta = +1).
     */
    public void updatePair(int fileId, int lhsColId, int rhsColId,
                           String lhsValue, String rhsValue) throws RocksDBException {
        updatePair(fileId, lhsColId, rhsColId, lhsValue, rhsValue, 1);
    }

    // -------------------------------------------------------------------------
    // Delete handling
    // -------------------------------------------------------------------------

    /**
     * Handles delete events (isDelete=true from FdRecord).
     * Deletes the row snapshot if leftmost, and applies delta = -1 to all RHS pairs.
     */
    public void handleDelete(int fileId, int lhsColId, String lhsValue,
                             Map<Integer, String> rhsColumns) throws RocksDBException {
        deleteRow(fileId, lhsColId, lhsValue);
        for (Map.Entry<Integer, String> rhs : rhsColumns.entrySet()) {
            updatePair(fileId, lhsColId, rhs.getKey(), lhsValue, rhs.getValue(), -1);
        }
    }
}
