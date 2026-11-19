package com.linkmonitor.master;

import it.unimi.dsi.fastutil.HashCommon;

import java.util.Comparator;

/** Directed source subseteq target reference between two attributes. */
record IndPairRef(int srcFile, int srcCol, int tgtFile, int tgtCol) implements Comparable<IndPairRef> {
    private static final Comparator<IndPairRef> ORDER =
            Comparator.comparingInt(IndPairRef::srcFile)
                    .thenComparingInt(IndPairRef::srcCol)
                    .thenComparingInt(IndPairRef::tgtFile)
                    .thenComparingInt(IndPairRef::tgtCol);

    ColumnRef source() {
        return new ColumnRef(srcFile, srcCol);
    }

    ColumnRef target() {
        return new ColumnRef(tgtFile, tgtCol);
    }

    @Override
    public int compareTo(IndPairRef other) {
        return ORDER.compare(this, other);
    }

    /**
     * The default record hash (31 * previous + next) gives many pairs of small ids the same
     * value, which leaves wide datasets with long HashMap buckets. Each attribute is packed
     * into a long without losing bits and the two are mixed instead.
     */
    @Override
    public int hashCode() {
        long source = ((long) srcFile << 32) | (srcCol & 0xFFFFFFFFL);
        long target = ((long) tgtFile << 32) | (tgtCol & 0xFFFFFFFFL);
        return Long.hashCode(HashCommon.mix(HashCommon.mix(source) ^ target));
    }
}
