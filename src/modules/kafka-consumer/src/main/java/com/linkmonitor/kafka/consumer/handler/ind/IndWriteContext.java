package com.linkmonitor.kafka.consumer.handler.ind;

import com.linkmonitor.kafka.consumer.handler.common.StateKeys;
import com.linkmonitor.kafka.consumer.store.AttrPair;
import com.linkmonitor.kafka.consumer.store.WriteContext;

import it.unimi.dsi.fastutil.longs.LongIterator;
import it.unimi.dsi.fastutil.longs.LongOpenHashSet;
import it.unimi.dsi.fastutil.longs.LongSet;

import org.rocksdb.RocksDBException;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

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
 * Membership — which attributes hold a value — is one RocksDB key per value listing them.
 * {@link #prefetch} loads the lists for a poll's values with one multiGet; lookups and changes
 * then go through this batch's map of value to attributes. A value that wasn't prefetched is
 * read from RocksDB on first use; anything this batch has changed is in the map, so that read
 * is never stale. Its lifetime is the owning WriteContext's — one poll batch, one partition —
 * and the map must not outlive it or be shared across partitions.
 *
 * The counters are served from memory; their keys exist so a restart can reload them. A poll
 * moves the same few counters many times (nearly every new value changes its attribute's
 * distinct count), so every changed membership list, distinct count and intersection count is
 * staged once, with its final value, when the batch is flushed ({@link #stageChanges}).
 */
public final class IndWriteContext {

    private final WriteContext ctx;

    /** Partition-scoped counters, authoritative in memory; outlive this batch. */
    private final Map<Long, Integer> distinct;
    private final Map<AttrPair, Integer> intersection;

    /** The attributes holding each value this batch has read or changed. */
    private Map<String, LongSet> members = new HashMap<>();

    // What changed since the last flush, staged by stageChanges().
    private final Set<String> changedValues = new HashSet<>();
    private final LongSet changedDistinct = new LongOpenHashSet();
    private final Set<AttrPair> changedIntersections = new HashSet<>();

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

    /** Loads the attribute lists of {@code values} with one RocksDB call, skipping values already known. */
    public void prefetch(Collection<String> values) throws RocksDBException {
        if (members.isEmpty()) {
            // Sized for every value up front, so the map never has to grow and rehash.
            members = HashMap.newHashMap(values.size());
        }
        List<String> toLoad = new ArrayList<>();
        List<byte[]> keys = new ArrayList<>();
        for (String value : values) {
            if (!members.containsKey(value)) {
                toLoad.add(value);
                keys.add(StateKeys.membershipKey(value));
            }
        }
        if (toLoad.isEmpty()) return;

        List<byte[]> lists = ctx.multiGet(keys);
        for (int i = 0; i < toLoad.size(); i++) {
            members.put(toLoad.get(i), StateKeys.decodeAttributes(lists.get(i)));
        }
    }

    /** The attributes currently holding {@code value}, including this batch's changes. Returns a fresh mutable set. */
    public LongSet membershipFor(String value) throws RocksDBException {
        return new LongOpenHashSet(attributesOf(value));
    }

    /** Records that {@code value} is present in {@code attr}. */
    public void addMembership(String value, long attr) throws RocksDBException {
        if (attributesOf(value).add(attr)) {
            changedValues.add(value);
        }
    }

    /** Records that {@code value} is no longer present in {@code attr}. */
    public void removeMembership(String value, long attr) throws RocksDBException {
        if (attributesOf(value).remove(attr)) {
            changedValues.add(value);
        }
    }

    /** Applies delta to how many distinct values {@code attr} holds, floored at 0. */
    public void adjustDistinct(long attr, int delta) {
        distinct.put(attr, Math.max(0, distinct.getOrDefault(attr, 0) + delta));
        changedDistinct.add(attr);
        ctx.unreported().addDistinct(attr);
    }

    /** Applies delta to how many values {@code a} and {@code b} share, floored at 0. */
    public void adjustIntersection(long a, long b, int delta) {
        AttrPair pair = AttrPair.of(a, b);
        intersection.put(pair, Math.max(0, intersection.getOrDefault(pair, 0) + delta));
        changedIntersections.add(pair);
        ctx.unreported().addIntersection(pair);
    }

    /**
     * Stages everything changed since the last flush, once each and with its final value: the
     * attribute list of each changed value (a value no attribute holds any more loses its key),
     * and each changed distinct and intersection count. Called by {@link WriteContext#flush}.
     */
    public void stageChanges() throws RocksDBException {
        for (String value : changedValues) {
            byte[] key = StateKeys.membershipKey(value);
            LongSet attrs = members.get(value);
            if (attrs.isEmpty()) {
                ctx.delete(key);
            } else {
                ctx.put(key, StateKeys.encodeAttributes(attrs));
            }
        }
        for (LongIterator it = changedDistinct.iterator(); it.hasNext(); ) {
            long attr = it.nextLong();
            ctx.put(StateKeys.distinctKey(attr), StateKeys.encodeInt(distinct.get(attr)));
        }
        for (AttrPair pair : changedIntersections) {
            ctx.put(StateKeys.intersectionKey(pair.smaller(), pair.larger()),
                    StateKeys.encodeInt(intersection.get(pair)));
        }
        changedValues.clear();
        changedDistinct.clear();
        changedIntersections.clear();
    }

    /** The batch's own set of attributes holding {@code value}, read from RocksDB on first use. */
    private LongSet attributesOf(String value) throws RocksDBException {
        LongSet attrs = members.get(value);
        if (attrs == null) {
            attrs = StateKeys.decodeAttributes(ctx.get(StateKeys.membershipKey(value)));
            members.put(value, attrs);
        }
        return attrs;
    }
}
