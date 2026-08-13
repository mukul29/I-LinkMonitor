package com.linkmonitor.kafka.consumer.handler;

import com.linkmonitor.kafka.consumer.store.StateStore;
import org.rocksdb.RocksDBException;

/**
 * Test/debug helper to query persisted IND state.
 */
public final class IndQuery {

    private IndQuery() {}

    public static boolean isSubset(StateStore store, String dsA, int fA, int cA, String dsB, int fB, int cB) throws RocksDBException {
        byte[] key = IndStateKeys.pairMissingKey(dsA, fA, cA, dsB, fB, cB);
        byte[] val = store.get(key);
        return IndStateKeys.decodeInt(val) == 0;
    }
}
