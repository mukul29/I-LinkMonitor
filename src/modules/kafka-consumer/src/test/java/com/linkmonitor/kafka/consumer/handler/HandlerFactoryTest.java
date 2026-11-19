package com.linkmonitor.kafka.consumer.handler;

import com.linkmonitor.kafka.consumer.LinkEventProto.InvertedIndexDelta;
import com.linkmonitor.kafka.consumer.MasterCatalogProto.DependencyKind;
import com.linkmonitor.kafka.consumer.handler.common.HandlerFactory;
import com.linkmonitor.kafka.consumer.handler.common.StateKeys;
import com.linkmonitor.kafka.consumer.handler.fds.FdsHandler;
import com.linkmonitor.kafka.consumer.store.AttrPair;
import com.linkmonitor.kafka.consumer.store.StateStore;
import com.linkmonitor.kafka.consumer.store.UnreportedChanges;
import com.linkmonitor.kafka.consumer.store.WriteContext;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.Test;

import java.nio.file.Files;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/** Only the handlers for the dependency types a run profiles are built, and only they do work. */
public class HandlerFactoryTest {

    private static final String UCC_IND_TOPIC = "debezium.ucc_ind";
    private static final String FD_TOPIC = "debezium.fds";
    private static final long COLUMN = StateKeys.packId(1, 1);

    /** The UCC and IND counts a partition ends up with after its records go through the factory. */
    private record Counts(Map<Long, Integer> violations, Map<Long, Integer> distinct) {}

    /** Sends each value into column 1 of file 1, one record each, through the factory's handler. */
    private static Counts feed(HandlerFactory factory, String... values) throws Exception {
        StateStore store = new StateStore(Files.createTempDirectory("factory-test-").toAbsolutePath().toString());
        Map<Long, Integer> violations = new HashMap<>();
        Map<Long, Integer> distinct = new HashMap<>();
        Map<AttrPair, Integer> intersection = new HashMap<>();
        try (WriteContext ctx = new WriteContext(store, violations, distinct, intersection, new HashMap<>(), new UnreportedChanges())) {
            long offset = 0;
            for (String value : values) {
                byte[] raw = InvertedIndexDelta.newBuilder()
                        .setValue(value).setFileId(1).putColumnDeltas(1, 1)
                        .build().toByteArray();
                factory.getHandler(UCC_IND_TOPIC).dispatch(new ConsumerRecord<>(UCC_IND_TOPIC, 0, offset++, value, raw), ctx);
            }
        } finally {
            store.close();
        }
        return new Counts(violations, distinct);
    }

    @Test
    public void fdOnlyRunHandlesOnlyTheFdTopic() {
        HandlerFactory factory = new HandlerFactory(EnumSet.of(DependencyKind.FD));

        assertNull(factory.getHandler(UCC_IND_TOPIC));
        assertTrue(factory.getHandler(FD_TOPIC) instanceof FdsHandler);
        assertEquals(Set.of(FD_TOPIC), factory.topics());
    }

    @Test
    public void uccOnlyRunCountsDuplicatesButKeepsNoIndState() throws Exception {
        HandlerFactory factory = new HandlerFactory(EnumSet.of(DependencyKind.UCC));
        assertNull(factory.getHandler(FD_TOPIC));

        Counts counts = feed(factory, "x", "x");

        assertEquals(1, (int) counts.violations().get(COLUMN));
        assertTrue(counts.distinct().isEmpty());
    }

    @Test
    public void indOnlyRunKeepsIndStateButCountsNoDuplicates() throws Exception {
        HandlerFactory factory = new HandlerFactory(EnumSet.of(DependencyKind.IND));

        Counts counts = feed(factory, "x", "x");

        assertEquals(1, (int) counts.distinct().get(COLUMN));
        assertTrue(counts.violations().isEmpty());
    }

    @Test
    public void allTypesHandleBothTopics() throws Exception {
        HandlerFactory factory = new HandlerFactory(EnumSet.allOf(DependencyKind.class));
        assertNotNull(factory.getHandler(FD_TOPIC));
        assertEquals(Set.of(UCC_IND_TOPIC, FD_TOPIC), factory.topics());

        Counts counts = feed(factory, "x", "x");

        assertEquals(1, (int) counts.violations().get(COLUMN));
        assertEquals(1, (int) counts.distinct().get(COLUMN));
    }
}
