package com.linkmonitor.kafka.consumer.store;

/** A directed functional dependency between two columns of the same file. */
public record FdPair(int fileId, int lhsColumnId, int rhsColumnId) {}
