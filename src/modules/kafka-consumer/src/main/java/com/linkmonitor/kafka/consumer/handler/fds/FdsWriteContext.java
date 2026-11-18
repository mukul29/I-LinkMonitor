package com.linkmonitor.kafka.consumer.handler.fds;

import com.linkmonitor.kafka.consumer.store.WriteContext;
import com.linkmonitor.kafka.consumer.store.FdPair;
import com.linkmonitor.kafka.consumer.handler.common.StateKeys;

import org.rocksdb.RocksDBException;

import java.util.Map;
import java.util.HashMap;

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
 */
public final class FdsWriteContext {

    private final WriteContext ctx;
    private final Map<FdPair, Integer> violations;

    public FdsWriteContext(WriteContext ctx, Map<FdPair, Integer> violations) {
        this.ctx = ctx;
        this.violations = violations != null ? violations : new HashMap<>();
    }

    /**
     * Records an insert for one directed pair (lhsColId -> rhsColId). A missing pair key reads
     * as 0: this row is the first with this (lhsValue, rhsValue).
     */
    public void recordInsert(int fileId, int lhsColId, int rhsColId,
                             String lhsValue, String rhsValue) throws RocksDBException {
        byte[] pairKey = FdsKeys.pairKey(fileId, lhsColId, rhsColId, lhsValue, rhsValue);
        int count = StateKeys.decodeInt(ctx.get(pairKey));
        ctx.put(pairKey, StateKeys.encodeInt(count + 1));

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
        byte[] pairKey = FdsKeys.pairKey(fileId, lhsColId, rhsColId, lhsValue, rhsValue);
        int count = StateKeys.decodeInt(ctx.get(pairKey));
        if (count == 0) {
            // This combination was never recorded — nothing to remove.
            return;
        }

        if (count == 1) {
            ctx.delete(pairKey);
            adjustDistinct(fileId, lhsColId, rhsColId, lhsValue, -1);
        } else {
            ctx.put(pairKey, StateKeys.encodeInt(count - 1));
        }
    }

    /** Moves lhsValue's distinct rhsValue count; crossing 1 <-> 2 changes whether it violates. */
    private void adjustDistinct(int fileId, int lhsColId, int rhsColId, String lhsValue, int delta)
            throws RocksDBException {
        byte[] distinctKey = FdsKeys.distinctKey(fileId, lhsColId, rhsColId, lhsValue);
        int before = StateKeys.decodeInt(ctx.get(distinctKey));
        int after = before + delta;

        if (after <= 0) {
            ctx.delete(distinctKey);
        } else {
            ctx.put(distinctKey, StateKeys.encodeInt(after));
        }
        updateViolationCount(fileId, lhsColId, rhsColId, before > 1, after > 1);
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
}
