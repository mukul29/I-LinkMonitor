package com.linkmonitor.master;

import java.util.Comparator;

/** Directed source subseteq target reference between two attributes. */
record IndPairRef(int srcFile, int srcCol, int tgtFile, int tgtCol) implements Comparable<IndPairRef> {
    private static final Comparator<IndPairRef> ORDER =
            Comparator.comparingInt(IndPairRef::srcFile)
                    .thenComparingInt(IndPairRef::srcCol)
                    .thenComparingInt(IndPairRef::tgtFile)
                    .thenComparingInt(IndPairRef::tgtCol);

    @Override
    public int compareTo(IndPairRef other) {
        return ORDER.compare(this, other);
    }
}
