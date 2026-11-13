package com.linkmonitor.kafka.consumer.handler;

import com.linkmonitor.kafka.consumer.LinkEventProto.FdRecord;
import com.linkmonitor.kafka.consumer.handler.common.PartitionStateLoader;
import com.linkmonitor.kafka.consumer.handler.common.StateKeys;
import com.linkmonitor.kafka.consumer.handler.fds.FdsHandler;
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
                assertEquals("debezium.fds", summary.getTopicName());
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
