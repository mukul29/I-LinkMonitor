package com.linkmonitor.kafka.consumer.handler;

import com.linkmonitor.kafka.consumer.LinkEventProto.InvertedIndexDelta;
import com.linkmonitor.kafka.consumer.handler.common.CompositeTopicHandler;
import com.linkmonitor.kafka.consumer.handler.common.StateKeys;
import com.linkmonitor.kafka.consumer.handler.common.TopicHandler;
import com.linkmonitor.kafka.consumer.store.AttrPair;
import com.linkmonitor.kafka.consumer.store.StateStore;
import com.linkmonitor.kafka.consumer.store.UnreportedChanges;
import com.linkmonitor.kafka.consumer.store.WriteContext;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.rocksdb.RocksDBException;

import java.io.IOException;
import java.nio.file.Files;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * One consumer partition over a throwaway RocksDB: the maps a worker would carry for it, a
 * {@link WriteContext} wired to them, and a handler chain to feed records through.
 *
 * Partitions are the unit that matters for these tests. Kafka routes by hash of the value
 * alone, so a single partition sees an arbitrary slice of the data and its counts are only
 * meaningful once combined — which is what {@link #subsetOf} does across instances.
 */
final class TestPartition implements AutoCloseable {

    final StateStore store;
    final Map<Long, Integer> violations = new HashMap<>();
    final Map<Long, Integer> distinct = new HashMap<>();
    final Map<AttrPair, Integer> intersection = new HashMap<>();
    final UnreportedChanges unreported = new UnreportedChanges();
    final WriteContext ctx;

    private final CompositeTopicHandler handler;
    private long offset = 0;

    /** Opens a partition whose records go through {@code handlers} after the frequency pass. */
    @SuppressWarnings({"unchecked", "rawtypes"})
    TestPartition(TopicHandler<InvertedIndexDelta>... handlers) throws IOException, RocksDBException {
        this.store = new StateStore(
                Files.createTempDirectory("ind-test-").toAbsolutePath().toString());
        this.ctx = new WriteContext(store, violations, distinct, intersection, new HashMap<>(), unreported);
        this.handler = new CompositeTopicHandler((TopicHandler[]) handlers);
    }

    /**
     * Feeds one delta record in, the way the producer emits them: one value, one file, and the
     * net change per column. Mirrors a single Kafka record, so several columns of the same file
     * gaining a value arrive together rather than as separate records.
     */
    TestPartition send(String value, int fileId, int... columnThenDelta) {
        Map<Integer, Integer> deltas = new LinkedHashMap<>();
        for (int i = 0; i < columnThenDelta.length; i += 2) {
            deltas.put(columnThenDelta[i], columnThenDelta[i + 1]);
        }
        byte[] raw = InvertedIndexDelta.newBuilder()
                .setValue(value).setFileId(fileId).putAllColumnDeltas(deltas)
                .build().toByteArray();
        handler.dispatch(new ConsumerRecord<>("debezium.ucc_ind", 0, offset++, value, raw), ctx);
        return this;
    }

    void flush() throws RocksDBException {
        ctx.flush();
    }

    /**
     * Whether A is contained in B across the given partitions, decided exactly as the master
     * does: every value A holds is one it shares with B.
     */
    static boolean subsetOf(int aFile, int aCol, int bFile, int bCol, TestPartition... partitions) {
        long a = StateKeys.packId(aFile, aCol);
        long b = StateKeys.packId(bFile, bCol);
        AttrPair pair = AttrPair.of(a, b);

        int held = 0, shared = 0;
        for (TestPartition p : partitions) {
            held += p.distinct.getOrDefault(a, 0);
            shared += p.intersection.getOrDefault(pair, 0);
        }
        // An attribute holding nothing is contained in everything; say so explicitly rather
        // than letting 0 == 0 decide it by accident.
        return held > 0 && held == shared;
    }

    /** How many distinct values an attribute holds here. */
    int distinctOf(int fileId, int columnId) {
        return distinct.getOrDefault(StateKeys.packId(fileId, columnId), 0);
    }

    /** How many values two attributes share here. */
    int sharedBy(int aFile, int aCol, int bFile, int bCol) {
        return intersection.getOrDefault(
                AttrPair.of(StateKeys.packId(aFile, aCol), StateKeys.packId(bFile, bCol)), 0);
    }

    @Override
    public void close() {
        ctx.close();
        store.close();
    }
}
