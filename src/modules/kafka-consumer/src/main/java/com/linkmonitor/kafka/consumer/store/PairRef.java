package com.linkmonitor.kafka.consumer.store;

/**
 * Directed pairMissing(src -> tgt) reference; source/target are (fileId, columnId) attributes.
 */
public record PairRef(int srcFile, int srcCol, int tgtFile, int tgtCol) {}
