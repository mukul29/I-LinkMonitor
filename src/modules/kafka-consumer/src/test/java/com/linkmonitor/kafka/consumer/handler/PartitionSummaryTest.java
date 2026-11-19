package com.linkmonitor.kafka.consumer.handler;

import com.linkmonitor.kafka.consumer.MasterPartitionProto.AggregatedPartitionData;
import com.linkmonitor.kafka.consumer.handler.common.PartitionStateLoader;
import com.linkmonitor.kafka.consumer.handler.common.StateKeys;
import com.linkmonitor.kafka.consumer.handler.ind.IndHandler;
import com.linkmonitor.kafka.consumer.handler.ucc.UccHandler;
import com.linkmonitor.kafka.consumer.store.AttrPair;
import org.apache.kafka.common.TopicPartition;
import org.junit.Test;

import java.util.Map;
import java.util.Set;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * A report to the master carries only what changed since the partition's last report, so every
 * counter change has to be recorded, and the summary has to hold exactly those entries.
 */
public class PartitionSummaryTest {

    private static final TopicPartition TP = new TopicPartition("debezium.ucc_ind", 0);
    private static final int F = 1, A = 1, B = 2;
    private static final long ATTR_A = StateKeys.packId(F, A), ATTR_B = StateKeys.packId(F, B);

    @Test
    public void reportsCarryOnlyTheCountersChangedSinceTheLastReport() throws Exception {
        try (TestPartition p = new TestPartition(new UccHandler(), new IndHandler())) {
            p.send("x", F, A, 1, B, 1).flush();   // x enters A and B: both distinct counts and A-B move

            assertEquals(Set.of(ATTR_A, ATTR_B), p.unreported.distinct());
            assertEquals(Set.of(AttrPair.of(ATTR_A, ATTR_B)), p.unreported.intersections());
            AggregatedPartitionData first = summary(p, true);
            assertEquals(2, first.getDistinctSnapshotCount());
            assertEquals(1, first.getIntersectionSnapshotCount());
            p.unreported.clear();   // what a report does once sent

            p.send("y", F, A, 1).flush();   // y enters A only: just A's distinct count moves

            AggregatedPartitionData second = summary(p, true);
            assertEquals(1, second.getDistinctSnapshotCount());
            assertEquals(ATTR_A, StateKeys.packId(second.getDistinctSnapshot(0).getFileId(),
                    second.getDistinctSnapshot(0).getColumnId()));
            assertEquals("A holds x and y", 2, second.getDistinctSnapshot(0).getNumber());
            assertEquals("A-B didn't change", 0, second.getIntersectionSnapshotCount());

            AggregatedPartitionData full = summary(p, false);
            assertEquals(2, full.getDistinctSnapshotCount());
            assertEquals(1, full.getIntersectionSnapshotCount());
        }
    }

    @Test
    public void uccViolationChangesAreRecorded() throws Exception {
        try (TestPartition p = new TestPartition(new UccHandler())) {
            p.send("x", F, A, 1).flush();
            p.unreported.clear();

            p.send("x", F, A, 1).flush();   // x twice in A: a duplicate

            assertTrue(p.unreported.uccViolations().contains(ATTR_A));
            assertEquals(1, summary(p, true).getSnapshot(0).getViolations(0).getNumber());
        }
    }

    /** The partition's summary: only the recorded changes, or every entry. */
    private static AggregatedPartitionData summary(TestPartition p, boolean changedOnly) {
        if (changedOnly) {
            return PartitionStateLoader.buildIncrementalPartitionSummary(
                    TP,
                    p.violations,
                    p.distinct,
                    p.intersection,
                    Map.of(),
                    p.unreported);
        }
        return PartitionStateLoader.buildPartitionSummary(
                TP,
                p.violations,
                p.distinct,
                p.intersection,
                Map.of());
    }
}
