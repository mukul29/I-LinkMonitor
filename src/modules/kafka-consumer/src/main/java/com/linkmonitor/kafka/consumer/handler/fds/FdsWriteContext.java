package com.linkmonitor.kafka.consumer.handler.fds;
import com.linkmonitor.kafka.consumer.store.WriteContext;
import org.rocksdb.RocksDBException;
import java.util.Map;

/**
 * FD-specific helper that wraps a {@link WriteContext} and provides clean read/write
 * operations for the two FD RocksDB buckets.
 *
 * Bucket 1 (FD_ROW, prefix 0x06) — tabular row snapshot:
 *   Stores the full row under the leftmost column's perspective.
 *   Key: (fileId, lhsColId, lhsValue)
 *   Value: { rhsColId -> rhsValue, ... }
 *
 * Bucket 2 (FD_PAIR, prefix 0x07) — directed pair violation tracker:
 *   For every (lhsColId -> rhsColId) pair and each lhsValue, tracks:
 *     - the first RHS value seen for that lhsValue
 *     - how many subsequent rows had a *different* RHS value (violations)
 *   Key: (fileId, lhsColId, rhsColId, lhsValue)
 *   Value: (firstRhsValue, violationCount)
 *
 * Both buckets are written via putUncached because we never read them back through the
 * count-key read cache — the FD buckets have their own read path (direct store.get).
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
        ctx.putUncached(key, value);
    }

    /**
     * Reads the stored rhs map for (fileId, lhsColId, lhsValue), or null if not found.
     */
    public Map<Integer, String> getRow(int fileId, int lhsColId,
                                       String lhsValue) throws RocksDBException {
        byte[] raw = ctx.get(FdsKeys.fdRowKey(fileId, lhsColId, lhsValue));
        return raw == null ? null : FdsKeys.decodeFdRowValue(raw);
    }

    // -------------------------------------------------------------------------
    // Bucket 2 — FD Pair Violation Tracker
    // -------------------------------------------------------------------------

    /**
     * Updates Bucket 2 for one directed pair (lhsColId -> rhsColId).
     *
     * Logic:
     *   - No existing entry → first occurrence: store (rhsValue, count=0)
     *   - Existing entry, same rhsValue → no violation, nothing changes
     *   - Existing entry, different rhsValue → increment violation count
     */
    public void updatePair(int fileId, int lhsColId, int rhsColId,
                           String lhsValue, String rhsValue) throws RocksDBException {

        byte[] key      = FdsKeys.fdPairKey(fileId, lhsColId, rhsColId, lhsValue);
        byte[] existing = ctx.get(key);

        if (existing == null) {
            // First time we see this (lhsValue) for this pair — no violation yet
            ctx.putUncached(key, FdsKeys.encodeFdPairValue(rhsValue, 0));

        } else {
            String firstRhsValue = FdsKeys.decodeFirstRhsValue(existing);

            if (!firstRhsValue.equals(rhsValue)) {
                // Different RHS value for the same LHS value → FD violation
                ctx.putUncached(key, FdsKeys.incrementViolationCount(existing));
            }
            // Same RHS value → no change needed
        }
    }

    /**
     * Reads the violation count for a specific (lhsColId -> rhsColId, lhsValue) pair.
     * Returns -1 if the pair has never been seen (key not present).
     */
    public int getViolationCount(int fileId, int lhsColId, int rhsColId,
                                 String lhsValue) throws RocksDBException {
        byte[] raw = ctx.get(FdsKeys.fdPairKey(fileId, lhsColId, rhsColId, lhsValue));
        return raw == null ? -1 : FdsKeys.decodeViolationCount(raw);
    }

    // -------------------------------------------------------------------------
    // Delete handling
    // -------------------------------------------------------------------------

    /**
     * TODO: Handle delete events (isDelete=true from FdRecord).
     * When a row is deleted, we need to decide whether to:
     *   - Remove the row from Bucket 1
     *   - Adjust or remove the violation count in Bucket 2
     * Leave this as a no-op for now.
     */
    public void handleDelete(int fileId, int lhsColId, String lhsValue,
                             Map<Integer, String> rhsColumns) {
        // TODO: implement delete logic for both buckets
    }
}

