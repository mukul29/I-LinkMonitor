package com.linkmonitor.kafka.consumer.handler;

import com.linkmonitor.kafka.consumer.LinkEventProto.FdRecord;
import com.linkmonitor.kafka.consumer.handler.common.PartitionStateLoader;
import com.linkmonitor.kafka.consumer.handler.common.StateKeys;
import com.linkmonitor.kafka.consumer.handler.fds.FdsHandler;
import com.linkmonitor.kafka.consumer.handler.fds.FdsKeys;
import com.linkmonitor.kafka.consumer.store.AttrPair;
import com.linkmonitor.kafka.consumer.store.FdPair;
import com.linkmonitor.kafka.consumer.store.ReadCache;
import com.linkmonitor.kafka.consumer.store.StateStore;
import com.linkmonitor.kafka.consumer.store.WriteContext;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.junit.Test;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;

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
            try (WriteContext ctx = new WriteContext(store, new ReadCache(100), uccViolations,
                    distinct, intersections, violations)) {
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
            try (WriteContext ctx = new WriteContext(store, new ReadCache(100),
                    new HashMap<>(), new HashMap<>(), new HashMap<>(), violations)) {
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
            try (WriteContext ctx = new WriteContext(store, new ReadCache(100),
                    new HashMap<>(), new HashMap<>(), new HashMap<>(), violations)) {
                dispatch(handler, ctx, row(1, 0, "s", 1, "x", false));
                dispatch(handler, ctx, row(1, 0, "s", 1, "x", false));
                dispatch(handler, ctx, row(1, 0, "s", 1, "y", false));
                ctx.flush();
            }
            assertEquals(2, StateKeys.decodeInt(store.get(FdsKeys.pairKey(1, 0, 1, "s", "x"))));
            assertEquals(1, StateKeys.decodeInt(store.get(FdsKeys.pairKey(1, 0, 1, "s", "y"))));
            assertEquals("s maps to two values", 2, StateKeys.decodeInt(store.get(FdsKeys.distinctKey(1, 0, 1, "s"))));
            assertEquals(1, (int) violations.get(new FdPair(1, 0, 1)));

            try (WriteContext ctx = new WriteContext(store, new ReadCache(100),
                    new HashMap<>(), new HashMap<>(), new HashMap<>(), violations)) {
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
            try (WriteContext ctx = new WriteContext(store, new ReadCache(100),
                    new HashMap<>(), new HashMap<>(), new HashMap<>(), violations)) {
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
