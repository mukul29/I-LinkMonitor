package com.linkmonitor.kafka.consumer.handler.common;

import com.linkmonitor.kafka.consumer.MasterPartitionProto.AggregatedPartitionData;
import com.linkmonitor.kafka.consumer.MasterPartitionProto.AttrDistinct;
import com.linkmonitor.kafka.consumer.MasterPartitionProto.AttrIntersection;
import com.linkmonitor.kafka.consumer.MasterPartitionProto.ColumnViolation;
import com.linkmonitor.kafka.consumer.MasterPartitionProto.FileViolationSummary;
import com.linkmonitor.kafka.consumer.MasterPartitionProto.FdViolation;
import com.linkmonitor.kafka.consumer.store.AttrPair;
import com.linkmonitor.kafka.consumer.store.FdPair;
import com.linkmonitor.kafka.consumer.store.StateStore;
import com.linkmonitor.kafka.consumer.store.UnreportedChanges;
import org.apache.kafka.common.TopicPartition;
import org.rocksdb.RocksDBException;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Utility for loading partition state snapshots from RocksDB and constructing
 * partition summary messages sent to the master node.
 */
public final class PartitionStateLoader {

    private PartitionStateLoader() {}

    /** Scans the v: keyspace once into an in-memory map for fast per-batch access. */
    public static Map<Long, Integer> loadViolations(StateStore store) throws RocksDBException {
        Map<Long, Integer> result = new HashMap<>();
        byte[] from = { StateKeys.VIOLATION_PREFIX };
        byte[] to   = { (byte) (StateKeys.VIOLATION_PREFIX + 1) };
        store.scan(from, to, (key, value) ->
                result.put(ByteBuffer.wrap(key, 1, 8).getLong(), StateKeys.decodeInt(value)));
        return result;
    }

    /** Loads how many distinct values each attribute holds in this partition. */
    public static Map<Long, Integer> loadDistinct(StateStore store) throws RocksDBException {
        Map<Long, Integer> result = new HashMap<>();
        byte[] from = { StateKeys.DISTINCT_PREFIX };
        byte[] to   = { (byte) (StateKeys.DISTINCT_PREFIX + 1) };
        store.scan(from, to, (key, value) ->
                result.put(ByteBuffer.wrap(key, 1, 8).getLong(), StateKeys.decodeInt(value)));
        return result;
    }

    /** Loads how many values each attribute pair shares in this partition. */
    public static Map<AttrPair, Integer> loadIntersections(StateStore store) throws RocksDBException {
        Map<AttrPair, Integer> result = new HashMap<>();
        byte[] from = { StateKeys.INTERSECTION_PREFIX };
        byte[] to   = { (byte) (StateKeys.INTERSECTION_PREFIX + 1) };
        store.scan(from, to, (key, value) -> {
            ByteBuffer buf = ByteBuffer.wrap(key, 1, 16);
            // Already canonical on disk, but go through of() so one place defines the ordering.
            result.put(AttrPair.of(buf.getLong(), buf.getLong()), StateKeys.decodeInt(value));
        });
        return result;
    }

    public static Map<FdPair, Integer> loadFdViolations(StateStore store) throws RocksDBException {
        Map<FdPair, Integer> result = new HashMap<>();
        byte[] from = { StateKeys.FD_VIOLATION_PREFIX };
        byte[] to = { (byte) (StateKeys.FD_VIOLATION_PREFIX + 1) };
        store.scan(from, to, (key, value) -> {
            ByteBuffer buf = ByteBuffer.wrap(key, 1, 12);
            result.put(new FdPair(buf.getInt(), buf.getInt(), buf.getInt()), StateKeys.decodeInt(value));
        });
        return result;
    }

    public static void logUccCandidates(TopicPartition tp, StateStore store) throws RocksDBException {
        byte[] from = { StateKeys.VIOLATION_PREFIX };
        byte[] to   = { (byte) (StateKeys.VIOLATION_PREFIX + 1) };

        List<String> uccs = new ArrayList<>();
        int[] total = {0};

        store.scan(from, to, (key, value) -> {
            total[0]++;
            if (StateKeys.decodeInt(value) == 0) {
                ByteBuffer buf = ByteBuffer.wrap(key, 1, 8);
                uccs.add("file=" + buf.getInt() + " col=" + buf.getInt());
            }
        });

        if (total[0] > 0) {
            System.out.printf("[UCC] %s  %d/%d UCC candidates: %s%n",
                    tp, uccs.size(), total[0],
                    uccs.isEmpty() ? "none" : String.join(", ", uccs));
        }
    }

    /**
     * Builds one partition summary message to be sent to the master node.
     * Uses direct file and column IDs to minimize message size.
     */
    public static AggregatedPartitionData buildPartitionSummary(TopicPartition tp,
                                                                   Map<Long, Integer> violations,
                                                                   Map<Long, Integer> distinct,
                                                                   Map<AttrPair, Integer> intersection,
                                                                   Map<FdPair, Integer> fdViolations) {
        Map<Integer, Map<Integer, Integer>> byFile = new HashMap<>();

        if (violations != null) {
            for (Map.Entry<Long, Integer> entry : violations.entrySet()) {
                long packed = entry.getKey();
                int fileId = StateKeys.unpackFileId(packed);
                int colId = StateKeys.unpackColumnId(packed);
                int count = entry.getValue();

                byFile.computeIfAbsent(fileId, k -> new HashMap<>())
                        .merge(colId, count, Integer::sum);
            }
        }

        AggregatedPartitionData.Builder builder = AggregatedPartitionData.newBuilder()
                .setPartitionId(tp.partition())
                // .setTopicName(tp.topic())
                .setSnapshotTimeMs(System.currentTimeMillis());

        for (Map.Entry<Integer, Map<Integer, Integer>> fileEntry : byFile.entrySet()) {
            FileViolationSummary.Builder fileBuilder = FileViolationSummary.newBuilder()
                    .setFileId(fileEntry.getKey());

            for (Map.Entry<Integer, Integer> colEntry : fileEntry.getValue().entrySet()) {
                fileBuilder.addViolations(
                        ColumnViolation.newBuilder()
                                .setColumnId(colEntry.getKey())
                                .setNumber(colEntry.getValue())
                                .build());
            }

            builder.addSnapshot(fileBuilder.build());
        }

        // IND contribution: this partition's distinct counts and shared-value counts. The
        // master needs both — a subset holds where distinct(A) equals intersection(A, B).
        if (distinct != null) {
            for (Map.Entry<Long, Integer> e : distinct.entrySet()) {
                long attr = e.getKey();
                builder.addDistinctSnapshot(AttrDistinct.newBuilder()
                        .setFileId(StateKeys.unpackFileId(attr))
                        .setColumnId(StateKeys.unpackColumnId(attr))
                        .setNumber(e.getValue())
                        .build());
            }
        }

        if (intersection != null) {
            for (Map.Entry<AttrPair, Integer> e : intersection.entrySet()) {
                AttrPair pair = e.getKey();
                builder.addIntersectionSnapshot(AttrIntersection.newBuilder()
                        .setAFileId(pair.smallerFile())
                        .setAColumnId(pair.smallerCol())
                        .setBFileId(pair.largerFile())
                        .setBColumnId(pair.largerCol())
                        .setNumber(e.getValue())
                        .build());
            }

            if (fdViolations != null) {
                for (Map.Entry<FdPair, Integer> e : fdViolations.entrySet()) {
                    FdPair pair = e.getKey();
                    builder.addFdViolations(FdViolation.newBuilder()
                            .setFileId(pair.fileId())
                            .setLhsColumnId(pair.lhsColumnId())
                            .setRhsColumnId(pair.rhsColumnId())
                            .setViolatingValues(e.getValue())
                            .build());
                }
            }
        }

        return builder.build();
    }

    /**
     * A partition summary holding only the entries changed since the partition's last report,
     * with their current values. The master keeps the last value each partition reported for
     * every entry, so the entries left out keep theirs.
     */
    public static AggregatedPartitionData buildIncrementalPartitionSummary(
            TopicPartition tp,
            Map<Long, Integer> violations,
            Map<Long, Integer> distinct,
            Map<AttrPair, Integer> intersection,
            Map<FdPair, Integer> fdViolations,
            UnreportedChanges changes) {
        return buildPartitionSummary(
                tp,
                onlyKeys(violations, changes.uccViolations()),
                onlyKeys(distinct, changes.distinct()),
                onlyKeys(intersection, changes.intersections()),
                onlyKeys(fdViolations, changes.fdViolations()));
    }

    /** The entries of {@code map} for {@code keys}; null stays null. */
    private static <K> Map<K, Integer> onlyKeys(Map<K, Integer> map, Collection<K> keys) {
        if (map == null) return null;
        Map<K, Integer> subset = new HashMap<>();
        for (K key : keys) {
            subset.put(key, map.getOrDefault(key, 0));
        }
        return subset;
    }
}
