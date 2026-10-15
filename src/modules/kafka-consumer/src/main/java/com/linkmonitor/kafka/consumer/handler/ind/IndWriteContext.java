package com.linkmonitor.kafka.consumer.handler.ind;

import com.linkmonitor.kafka.consumer.handler.common.StateKeys;
import com.linkmonitor.kafka.consumer.store.AttrPair;
import com.linkmonitor.kafka.consumer.store.WriteContext;

import it.unimi.dsi.fastutil.longs.LongOpenHashSet;
import it.unimi.dsi.fastutil.longs.LongSet;

import org.rocksdb.RocksDBException;

import java.util.HashMap;
import java.util.Map;

/**
 * IND-specific view over a {@link WriteContext}: owns the partition's IND counters and its
 * membership bookkeeping, so {@link IndHandler} deals in attributes and never in key bytes.
 *
 * The partition contributes two counters per attribute pair rather than a directed count of
 * what is missing: {@code distinct(A)} and {@code intersection(A, B)}. Both only ever move
 * when this partition directly observes a value entering or leaving an attribute, so neither
 * depends on the partition having heard of every attribute — an attribute whose values all
 * hash elsewhere simply never appears here, and contributes nothing rather than silently
 * skewing a count. The master sums both across partitions and reads off A subseteq B as
 * {@code distinct(A) == intersection(A, B)}.
 *
 * Its lifetime is the owning WriteContext's — one poll batch, one partition — and that is
 * load-bearing. {@link #membershipFor} answers from a RocksDB prefix scan, which only sees
 * durably committed state; the overlay below carries the membership writes staged into this
 * batch but not yet flushed. Outliving the batch, or being shared across partitions, would
 * make that overlay describe writes that are already durable or belong to another store.
 *
 * No IND keyspace is read back through {@link WriteContext#get} — the counters are served
 * from memory and membership from the scan — so all of them stage past the read cache,
 * leaving it to the count keys it exists for.
 */
public final class IndWriteContext {

    private static final byte[] PRESENT = new byte[] {1};

    private final WriteContext ctx;

    /** Partition-scoped counters, authoritative in memory; outlive this batch. */
    private final Map<Long, Integer> distinct;
    private final Map<AttrPair, Integer> intersection;

    /**
     * Membership staged in this batch, per value: TRUE added, FALSE removed. One slot per
     * (value, attribute), so an attribute that leaves and re-enters within the same batch just
     * overwrites and the last write stands.
     */
    private final Map<String, Map<Long, Boolean>> overlay = new HashMap<>();

    public IndWriteContext(WriteContext ctx,
                           Map<Long, Integer> distinct,
                           Map<AttrPair, Integer> intersection) {
        this.ctx = ctx;
        this.distinct = distinct != null ? distinct : new HashMap<>();
        this.intersection = intersection != null ? intersection : new HashMap<>();
    }

    /** In-memory view of how many distinct values each attribute holds. */
    public Map<Long, Integer> distinct() {
        return distinct;
    }

    /** In-memory view of how many values each attribute pair shares. */
    public Map<AttrPair, Integer> intersection() {
        return intersection;
    }

    /**
     * The attributes currently holding {@code value}: one prefix scan of the durable membership
     * range, corrected by whatever this batch has staged. Returns a fresh mutable set.
     */
    public LongSet membershipFor(String value) throws RocksDBException {
        LongSet present = new LongOpenHashSet();
        ctx.scanKeys(StateKeys.membershipPrefixForValue(value),
            StateKeys.membershipUpperForValue(value),
            key -> present.add(StateKeys.unpackMembershipAttr(key)));

        Map<Long, Boolean> staged = overlay.get(value);
        if (staged != null) {
            staged.forEach((attr, added) -> {
                if (added) present.add((long) attr); else present.remove((long) attr);
            });
        }
        return present;
    }

    /** Records that {@code value} is present in {@code attr}. */
    public void addMembership(String value, long attr) throws RocksDBException {
        ctx.putUncached(StateKeys.membershipKey(value, attr), PRESENT);
        overlay.computeIfAbsent(value, v -> new HashMap<>()).put(attr, Boolean.TRUE);
    }

    /** Records that {@code value} is no longer present in {@code attr}. */
    public void removeMembership(String value, long attr) throws RocksDBException {
        ctx.deleteUncached(StateKeys.membershipKey(value, attr));
        overlay.computeIfAbsent(value, v -> new HashMap<>()).put(attr, Boolean.FALSE);
    }

    /** Applies delta to how many distinct values {@code attr} holds, floored at 0. */
    public void adjustDistinct(long attr, int delta) throws RocksDBException {
        int updated = Math.max(0, distinct.getOrDefault(attr, 0) + delta);
        distinct.put(attr, updated);
        ctx.putUncached(StateKeys.distinctKey(attr), StateKeys.encodeInt(updated));
    }

    /** Applies delta to how many values {@code a} and {@code b} share, floored at 0. */
    public void adjustIntersection(long a, long b, int delta) throws RocksDBException {
        AttrPair pair = AttrPair.of(a, b);
        int updated = Math.max(0, intersection.getOrDefault(pair, 0) + delta);
        intersection.put(pair, updated);
        ctx.putUncached(StateKeys.intersectionKey(pair.smaller(), pair.larger()),
                        StateKeys.encodeInt(updated));
    }
}
