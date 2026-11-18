package com.linkmonitor.master;

import java.util.Comparator;

public record FdRef(int fileId, int lhsColumnId, int rhsColumnId) implements Comparable<FdRef> {
    private static final Comparator<FdRef> ORDER = Comparator
        .comparingInt(FdRef::fileId)
        .thenComparingInt(FdRef::lhsColumnId)
        .thenComparingInt(FdRef::rhsColumnId);

    @Override
    public int compareTo(FdRef other) {
        return ORDER.compare(this, other);
    }
}
