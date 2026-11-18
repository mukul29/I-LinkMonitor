package com.linkmonitor.master;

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
}
