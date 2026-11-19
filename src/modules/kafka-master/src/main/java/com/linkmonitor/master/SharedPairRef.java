package com.linkmonitor.master;

import it.unimi.dsi.fastutil.HashCommon;

/**
 * Unordered pair of attributes, keying how many values the two share.
 *
 * Sharing is symmetric, so the two columns are sorted on construction and both directions
 * of a pair land on the same entry — build these only through {@link #of}.
 */
public record SharedPairRef(ColumnRef first, ColumnRef second) {
    static SharedPairRef of(ColumnRef a, ColumnRef b) {
        return a.compareTo(b) <= 0 ? new SharedPairRef(a, b) : new SharedPairRef(b, a);
    }

    /**
     * The default record hash (31 * first + second) gives many pairs of small ids the same
     * value: MusicBrainz's 555,985 pairs get only 70,921 distinct ones. Each attribute is
     * packed into a long without losing bits and the two are mixed instead.
     */
    @Override
    public int hashCode() {
        long a = ((long) first.fileId() << 32) | (first.columnId() & 0xFFFFFFFFL);
        long b = ((long) second.fileId() << 32) | (second.columnId() & 0xFFFFFFFFL);
        return Long.hashCode(HashCommon.mix(HashCommon.mix(a) ^ b));
    }
}
