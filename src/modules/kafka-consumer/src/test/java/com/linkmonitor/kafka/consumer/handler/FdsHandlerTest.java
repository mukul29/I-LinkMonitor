package com.linkmonitor.kafka.consumer.handler;

import com.linkmonitor.kafka.consumer.LinkEventProto.FdRecord;
import com.linkmonitor.kafka.consumer.handler.common.PartitionStateLoader;
import com.linkmonitor.kafka.consumer.handler.common.StateKeys;
import com.linkmonitor.kafka.consumer.handler.fds.FdsHandler;
import com.linkmonitor.kafka.consumer.handler.fds.FdsKeys;
import com.linkmonitor.kafka.consumer.store.AttrPair;
import com.linkmonitor.kafka.consumer.store.FdPair;
import com.linkmonitor.kafka.consumer.store.StateStore;
import com.linkmonitor.kafka.consumer.store.UnreportedChanges;
import com.linkmonitor.kafka.consumer.store.WriteContext;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.junit.Test;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import static org.junit.Assert.assertEquals;

public class FdsHandlerTest {

    @Test
    public void detectsAndClearsFdViolationsAsRowsChange() throws Exception {
        Path path = Files.createTempDirectory("fd-state-");
        StateStore store = new StateStore(path.toString());
        Map<FdPair, Integer> violations = new HashMap<>();
        Map<Long, Integer> uccViolations = new HashMap<>();
        Map<Long, Integer> distinct = new HashMap<>();
        Map<AttrPair, Integer> intersections = new HashMap<>();
        FdsHandler handler = new FdsHandler();

        try {
            try (WriteContext ctx = new WriteContext(store, uccViolations,
                    distinct, intersections, violations, new UnreportedChanges())) {
                dispatch(handler, ctx, row(1, 4, "x", 5, "one", false));
                dispatch(handler, ctx, row(1, 4, "x", 5, "two", false));
                assertEquals(1, (int) violations.get(new FdPair(1, 4, 5)));
                var summary = PartitionStateLoader.buildPartitionSummary(
                        new TopicPartition("debezium.fds", 0), Map.of(), Map.of(), Map.of(), violations);
                assertEquals(1, summary.getFdViolationsCount());
                assertEquals(1, summary.getFdViolations(0).getViolatingValues());
                ctx.flush();

                dispatch(handler, ctx, row(1, 4, "x", 5, "two", false));
                assertEquals("repeated RHS values are not extra violations",
                        1, (int) violations.get(new FdPair(1, 4, 5)));
                dispatch(handler, ctx, row(1, 4, "x", 5, "two", true));
                assertEquals("one remaining occurrence of the conflicting value still violates",
                        1, (int) violations.get(new FdPair(1, 4, 5)));
                dispatch(handler, ctx, row(1, 4, "x", 5, "two", true));
                assertEquals("removing the last conflicting row restores the FD",
                        0, (int) violations.get(new FdPair(1, 4, 5)));
                ctx.flush();
            }

            Map<FdPair, Integer> restored = PartitionStateLoader.loadFdViolations(store);
            assertEquals(0, (int) restored.get(new FdPair(1, 4, 5)));
            assertEquals(0, StateKeys.decodeInt(store.get(StateKeys.fdViolationKey(1, 4, 5))));
        } finally {
            store.close();
        }
    }

    @Test
    public void stagedSameBatchWritesAreReadByFollowingEvents() throws Exception {
        Path path = Files.createTempDirectory("fd-batch-state-");
        StateStore store = new StateStore(path.toString());
        Map<FdPair, Integer> violations = new HashMap<>();
        FdsHandler handler = new FdsHandler();

        try {
            try (WriteContext ctx = new WriteContext(store,
                    new HashMap<>(), new HashMap<>(), new HashMap<>(), violations, new UnreportedChanges())) {
                dispatch(handler, ctx, row(2, 1, "key", 2, "left", false));
                dispatch(handler, ctx, row(2, 1, "key", 2, "right", false));
                assertEquals(1, (int) violations.get(new FdPair(2, 1, 2)));
                dispatch(handler, ctx, row(2, 1, "key", 2, "right", true));
                assertEquals(0, (int) violations.get(new FdPair(2, 1, 2)));
                ctx.flush();
            }
        } finally {
            store.close();
        }
    }

    @Test
    public void keepsOneCountPerValuePairAndRemovesThemOnDelete() throws Exception {
        Path path = Files.createTempDirectory("fd-pair-state-");
        StateStore store = new StateStore(path.toString());
        Map<FdPair, Integer> violations = new HashMap<>();
        FdsHandler handler = new FdsHandler();

        try {
            try (WriteContext ctx = new WriteContext(store,
                    new HashMap<>(), new HashMap<>(), new HashMap<>(), violations, new UnreportedChanges())) {
                dispatch(handler, ctx, row(1, 0, "s", 1, "x", false));
                dispatch(handler, ctx, row(1, 0, "s", 1, "x", false));
                dispatch(handler, ctx, row(1, 0, "s", 1, "y", false));
                ctx.flush();
            }
            assertEquals(2, StateKeys.decodeInt(store.get(FdsKeys.pairKey(1, 0, 1, "s", "x"))));
            assertEquals(1, StateKeys.decodeInt(store.get(FdsKeys.pairKey(1, 0, 1, "s", "y"))));
            assertEquals("s maps to two values", 2, StateKeys.decodeInt(store.get(FdsKeys.distinctKey(1, 0, 1, "s"))));
            assertEquals(1, (int) violations.get(new FdPair(1, 0, 1)));

            try (WriteContext ctx = new WriteContext(store,
                    new HashMap<>(), new HashMap<>(), new HashMap<>(), violations, new UnreportedChanges())) {
                dispatch(handler, ctx, row(1, 0, "s", 1, "x", true));
                dispatch(handler, ctx, row(1, 0, "s", 1, "x", true));
                dispatch(handler, ctx, row(1, 0, "s", 1, "y", true));
                ctx.flush();
            }
            assertEquals("no pair counts left", 0, keysUnder(store, StateKeys.FD_PAIR_PREFIX));
            assertEquals("no distinct counts left", 0, keysUnder(store, StateKeys.FD_DISTINCT_PREFIX));
            assertEquals(0, (int) violations.get(new FdPair(1, 0, 1)));
        } finally {
            store.close();
        }
    }

    /** Without the length prefix, ("ab", "c") and ("a", "bc") would share one pair key. */
    @Test
    public void valuePairsThatConcatenateAlikeStaySeparate() throws Exception {
        Path path = Files.createTempDirectory("fd-key-state-");
        StateStore store = new StateStore(path.toString());
        Map<FdPair, Integer> violations = new HashMap<>();
        FdsHandler handler = new FdsHandler();

        try {
            try (WriteContext ctx = new WriteContext(store,
                    new HashMap<>(), new HashMap<>(), new HashMap<>(), violations, new UnreportedChanges())) {
                dispatch(handler, ctx, row(1, 0, "ab", 1, "c", false));
                dispatch(handler, ctx, row(1, 0, "a", 1, "bc", false));
                dispatch(handler, ctx, row(1, 0, "a", 1, "zz", false));
                assertEquals("\"a\" maps to bc and zz", 1, (int) violations.get(new FdPair(1, 0, 1)));
                ctx.flush();
            }
        } finally {
            store.close();
        }
    }

    /**
     * Prefetching a poll's keys must not change the outcome. The second poll needs the first
     * poll's flushed state, and inserts then deletes the same pair before moving on.
     */
    @Test
    public void prefetchedPollsGiveTheSameStateAsUnprefetchedOnes() throws Exception {
        List<List<FdRecord>> polls = List.of(
                List.of(row(1, 0, "s", 1, "x", false),
                        row(1, 0, "s", 1, "x", false)),
                List.of(row(1, 0, "s", 1, "y", false),    // s now maps to x and y
                        row(1, 0, "s", 1, "y", true),     // and back to just x
                        row(1, 0, "s", 1, "z", false),    // s maps to x and z
                        row(1, 0, "t", 1, "z", false)));

        PollResult prefetched = process(polls, true);
        PollResult unprefetched = process(polls, false);

        assertEquals(unprefetched, prefetched);
        assertEquals("s maps to x and z", 1, (int) prefetched.violations().get(new FdPair(1, 0, 1)));
    }

    /** FD violation counts, and every stored FD key with its count. */
    private record PollResult(Map<FdPair, Integer> violations, Map<String, Integer> stored) {}

    private static PollResult process(List<List<FdRecord>> polls, boolean prefetch) throws Exception {
        StateStore store = new StateStore(Files.createTempDirectory("fd-prefetch-state-").toString());
        Map<FdPair, Integer> violations = new HashMap<>();
        FdsHandler handler = new FdsHandler();
        try {
            long offset = 0;
            for (List<FdRecord> poll : polls) {
                List<ConsumerRecord<String, byte[]>> records = new ArrayList<>();
                for (FdRecord message : poll) {
                    records.add(new ConsumerRecord<>("debezium.fds", 0, offset++, "key", message.toByteArray()));
                }
                try (WriteContext ctx = new WriteContext(store,
                        new HashMap<>(), new HashMap<>(), new HashMap<>(), violations, new UnreportedChanges())) {
                    if (prefetch) {
                        handler.prepareBatch(records, ctx);
                    }
                    for (ConsumerRecord<String, byte[]> record : records) {
                        handler.dispatch(record, ctx);
                    }
                    ctx.flush();
                }
            }
            Map<String, Integer> stored = new TreeMap<>();
            for (byte prefix : new byte[]{StateKeys.FD_PAIR_PREFIX, StateKeys.FD_DISTINCT_PREFIX}) {
                store.scan(new byte[]{prefix}, new byte[]{(byte) (prefix + 1)},
                        (key, value) -> stored.put(Arrays.toString(key), StateKeys.decodeInt(value)));
            }
            return new PollResult(new HashMap<>(violations), stored);
        } finally {
            store.close();
        }
    }

    private static int keysUnder(StateStore store, byte prefix) throws Exception {
        int[] count = {0};
        store.scan(new byte[]{prefix}, new byte[]{(byte) (prefix + 1)}, (key, value) -> count[0]++);
        return count[0];
    }

    private static FdRecord row(int file, int lhsColumn, String lhsValue,
                                int rhsColumn, String rhsValue, boolean delete) {
        return FdRecord.newBuilder()
                .setFileId(file)
                .setLhsColumnId(lhsColumn)
                .setLhsValue(lhsValue)
                .putRhsColumns(rhsColumn, rhsValue)
                .setIsDelete(delete)
                .build();
    }

    private static void dispatch(FdsHandler handler, WriteContext ctx, FdRecord message) {
        handler.dispatch(new ConsumerRecord<>("debezium.fds", 0, 0L,
                "key", message.toByteArray()), ctx);
    }
}
