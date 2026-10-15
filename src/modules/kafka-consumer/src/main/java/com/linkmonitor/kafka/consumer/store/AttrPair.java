package com.linkmonitor.kafka.consumer.store;

import com.linkmonitor.kafka.consumer.handler.common.StateKeys;

/**
 * An unordered pair of attributes, used to key how many values the two share.
 *
 * Sharing is symmetric — |A n B| is |B n A| — so the pair carries no direction and the two
 * packed ids are sorted at construction. That canonical order is what lets one counter serve
 * both directions; build these only through {@link #of}, since a pair assembled in the wrong
 * order would be counted as a second, separate pair.
 *
 * Held packed rather than as four ints because it is built once per shared value observed,
 * and hashed into the intersection map on each one. The derived accessors unpack on demand,
 * for the reporting path that needs ids apart.
 */
public record AttrPair(long smaller, long larger) {

    /** Pairs two attributes in either order. */
    public static AttrPair of(long a, long b) {
        return a <= b ? new AttrPair(a, b) : new AttrPair(b, a);
    }

    /** Pairs two attributes given as loose file/column ids. */
    public static AttrPair of(int aFile, int aCol, int bFile, int bCol) {
        return of(StateKeys.packId(aFile, aCol), StateKeys.packId(bFile, bCol));
    }

    public int smallerFile() { return StateKeys.unpackFileId(smaller); }

    public int smallerCol() { return StateKeys.unpackColumnId(smaller); }

    public int largerFile() { return StateKeys.unpackFileId(larger); }

    public int largerCol() { return StateKeys.unpackColumnId(larger); }
}
