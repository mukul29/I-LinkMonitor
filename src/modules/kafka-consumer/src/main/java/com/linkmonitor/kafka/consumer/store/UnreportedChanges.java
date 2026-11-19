package com.linkmonitor.kafka.consumer.store;

import it.unimi.dsi.fastutil.longs.LongOpenHashSet;
import it.unimi.dsi.fastutil.longs.LongSet;

import java.util.HashSet;
import java.util.Set;

/**
 * The counters of one partition that changed since its last report to the master: UCC
 * violation counts, IND distinct and intersection counts, and FD violation counts. A report
 * then carries only these, with their current values; the master keeps the last value each
 * partition reported for every entry, so an entry left out of a report keeps its value.
 *
 * Partition-scoped like the counters themselves: it outlives the poll batches that fill it,
 * and is cleared by the report that sends its entries.
 */
public final class UnreportedChanges {

    private final LongSet uccViolations = new LongOpenHashSet();
    private final LongSet distinct = new LongOpenHashSet();
    private final Set<AttrPair> intersections = new HashSet<>();
    private final Set<FdPair> fdViolations = new HashSet<>();

    /** The UCC violation count of attribute {@code attr} changed. */
    public void addUccViolation(long attr) {
        uccViolations.add(attr);
    }

    /** The distinct count of attribute {@code attr} changed. */
    public void addDistinct(long attr) {
        distinct.add(attr);
    }

    /** The intersection count of {@code pair} changed. */
    public void addIntersection(AttrPair pair) {
        intersections.add(pair);
    }

    /** The FD violation count of {@code pair} changed. */
    public void addFdViolation(FdPair pair) {
        fdViolations.add(pair);
    }

    public LongSet uccViolations() {
        return uccViolations;
    }

    public LongSet distinct() {
        return distinct;
    }

    public Set<AttrPair> intersections() {
        return intersections;
    }

    public Set<FdPair> fdViolations() {
        return fdViolations;
    }

    public boolean isEmpty() {
        return uccViolations.isEmpty() && distinct.isEmpty()
                && intersections.isEmpty() && fdViolations.isEmpty();
    }

    public void clear() {
        uccViolations.clear();
        distinct.clear();
        intersections.clear();
        fdViolations.clear();
    }
}
