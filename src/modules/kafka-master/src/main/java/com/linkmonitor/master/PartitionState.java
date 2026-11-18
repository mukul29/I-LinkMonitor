package com.linkmonitor.master;

import java.util.HashMap;

/**
 * The latest counts one Kafka partition has reported, grouped because a partition's maps are
 * always created together and looked up together.
 *
 * UCC and FD arrive as violation counts. IND arrives as the two counts its verdict is computed
 * from — distinct values per attribute, shared values per pair — rather than a per-pair result,
 * so either can be updated without the other.
 */
record PartitionState(
        HashMap<FdRef, Integer> fdViolations,
        HashMap<ColumnRef, Integer> distinct,
        HashMap<SharedPairRef, Integer> shared,
        HashMap<ColumnRef, Integer> uccViolations) {}
