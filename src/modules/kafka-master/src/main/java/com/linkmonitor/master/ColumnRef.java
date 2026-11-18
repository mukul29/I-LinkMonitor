package com.linkmonitor.master;

import java.util.Comparator;

/** Identifies one column of one file. Column ids are scoped per file, never global. */
public record ColumnRef(int fileId, int columnId) implements Comparable<ColumnRef> {
    private static final Comparator<ColumnRef> ORDER =
            Comparator.comparingInt(ColumnRef::fileId).thenComparingInt(ColumnRef::columnId);

    @Override
    public int compareTo(ColumnRef other) {
        return ORDER.compare(this, other);
    }
}
