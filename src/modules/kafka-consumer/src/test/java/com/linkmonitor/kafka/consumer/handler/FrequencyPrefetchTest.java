package com.linkmonitor.kafka.consumer.handler;

import com.linkmonitor.kafka.consumer.LinkEventProto.InvertedIndexDelta;
import com.linkmonitor.kafka.consumer.handler.common.CompositeTopicHandler;
import com.linkmonitor.kafka.consumer.handler.common.StateKeys;
import com.linkmonitor.kafka.consumer.handler.common.TopicHandler;
import com.linkmonitor.kafka.consumer.handler.ind.IndHandler;
import com.linkmonitor.kafka.consumer.handler.ucc.UccHandler;
import com.linkmonitor.kafka.consumer.store.AttrPair;
import com.linkmonitor.kafka.consumer.store.StateStore;
import com.linkmonitor.kafka.consumer.store.UnreportedChanges;
import com.linkmonitor.kafka.consumer.store.WriteContext;
import it.unimi.dsi.fastutil.longs.LongSet;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.Test;

import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;

/** Prefetching a poll's counts must not change what UCC and IND end up with. */
public class FrequencyPrefetchTest {

    /**
     * Later polls need the earlier polls' flushed counts and memberships. The second poll updates
     * one count twice (a duplicate that appears and disappears within the poll) and moves a value
     * between columns; the third takes a value out of its last attribute and takes another out
     * and back in within the poll.
     */
    @Test
    public void prefetchedPollsGiveTheSameStateAsUnprefetchedOnes() throws Exception {
        List<List<InvertedIndexDelta>> polls = List.of(
                List.of(delta("a", 1, 1, 1, 2, 1),    // a enters columns 1 and 2 of file 1
                        delta("b", 1, 1, 1),
                        delta("a", 2, 1, 1)),         // and column 1 of file 2
                List.of(delta("a", 1, 1, 1),          // a twice in column 1: a duplicate
                        delta("a", 1, 1, -1),         // and back to once, in the same poll
                        delta("b", 1, 1, -1, 2, 1),   // b leaves column 1 for column 2
                        delta("c", 2, 1, 1)),
                List.of(delta("b", 1, 2, -1),         // b leaves its last attribute
                        delta("c", 2, 1, -1),         // c leaves and comes back in one poll
                        delta("c", 2, 1, 1)));

        PollResult prefetched = process(polls, true);
        PollResult unprefetched = process(polls, false);

        assertEquals(unprefetched, prefetched);
        assertEquals("the duplicate came and went", 0, (int) prefetched.violations().get(StateKeys.packId(1, 1)));
        assertNull("no attribute holds b, so it has no membership key",
                prefetched.stored().get(Arrays.toString(StateKeys.membershipKey("b"))));
        assertEquals("c is back in column 1 of file 2",
                Arrays.toString(StateKeys.encodeAttributes(LongSet.of(StateKeys.packId(2, 1)))),
                prefetched.stored().get(Arrays.toString(StateKeys.membershipKey("c"))));
    }

    /** UCC and IND counters, and every stored UCC/IND key with its value. */
    private record PollResult(Map<Long, Integer> violations, Map<Long, Integer> distinct,
                              Map<AttrPair, Integer> intersection, Map<String, String> stored) {}

    @SuppressWarnings("unchecked")
    private static PollResult process(List<List<InvertedIndexDelta>> polls, boolean prefetch) throws Exception {
        StateStore store = new StateStore(Files.createTempDirectory("frequency-prefetch-state-").toString());
        Map<Long, Integer> violations = new HashMap<>();
        Map<Long, Integer> distinct = new HashMap<>();
        Map<AttrPair, Integer> intersection = new HashMap<>();
        CompositeTopicHandler handler = new CompositeTopicHandler(
                (TopicHandler[]) new TopicHandler[]{new UccHandler(), new IndHandler()});
        try {
            long offset = 0;
            for (List<InvertedIndexDelta> poll : polls) {
                List<ConsumerRecord<String, byte[]>> records = new ArrayList<>();
                for (InvertedIndexDelta message : poll) {
                    records.add(new ConsumerRecord<>("debezium.ucc_ind", 0, offset++,
                            message.getValue(), message.toByteArray()));
                }
                try (WriteContext ctx = new WriteContext(store, violations, distinct, intersection, new HashMap<>(), new UnreportedChanges())) {
                    if (prefetch) {
                        handler.prepareBatch(records, ctx);
                    }
                    for (ConsumerRecord<String, byte[]> record : records) {
                        handler.dispatch(record, ctx);
                    }
                    ctx.flush();
                }
            }
            // Counts, UCC violations, IND membership, intersections and distinct counts.
            Map<String, String> stored = new TreeMap<>();
            store.scan(new byte[]{StateKeys.COUNT_PREFIX}, new byte[]{(byte) (StateKeys.DISTINCT_PREFIX + 1)},
                    (key, value) -> stored.put(Arrays.toString(key), Arrays.toString(value)));
            return new PollResult(new HashMap<>(violations), new HashMap<>(distinct),
                    new HashMap<>(intersection), stored);
        } finally {
            store.close();
        }
    }

    /** One record: {@code value} in {@code fileId}, with (column, delta) pairs. */
    private static InvertedIndexDelta delta(String value, int fileId, int... columnThenDelta) {
        Map<Integer, Integer> deltas = new LinkedHashMap<>();
        for (int i = 0; i < columnThenDelta.length; i += 2) {
            deltas.put(columnThenDelta[i], columnThenDelta[i + 1]);
        }
        return InvertedIndexDelta.newBuilder()
                .setValue(value).setFileId(fileId).putAllColumnDeltas(deltas).build();
    }
}
