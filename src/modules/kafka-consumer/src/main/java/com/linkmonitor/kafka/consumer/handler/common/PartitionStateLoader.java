package com.linkmonitor.kafka.consumer.handler.common;

import com.linkmonitor.kafka.consumer.MasterPartitionProto.AggregatedUccPartitionData;
import com.linkmonitor.kafka.consumer.MasterPartitionProto.ColumnViolation;
import com.linkmonitor.kafka.consumer.MasterPartitionProto.FileViolationSummary;
import com.linkmonitor.kafka.consumer.MasterPartitionProto.IndPair;
import com.linkmonitor.kafka.consumer.store.PairRef;
import com.linkmonitor.kafka.consumer.store.StateStore;
import org.apache.kafka.common.TopicPartition;
import org.rocksdb.RocksDBException;

import java.nio.ByteBuffer;
import java.util.ArrayList;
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
        byte[] from = { UccStateKeys.VIOLATION_PREFIX };
        byte[] to   = { (byte) (UccStateKeys.VIOLATION_PREFIX + 1) };
        store.scan(from, to, (key, value) -> {
            ByteBuffer wrapped = ByteBuffer.wrap(key);
            wrapped.get();  // skip prefix byte
            int fileId = wrapped.getInt();
            int colId  = wrapped.getInt();
            result.put(UccStateKeys.packId(fileId, colId), UccStateKeys.decodeInt(value));
        });
        return result;
    }

    /** Loads the partition-local pairMissing map from RocksDB into an in-memory map. */
    public static Map<PairRef, Integer> loadPairMissing(StateStore store) throws RocksDBException {
        Map<PairRef, Integer> result = new HashMap<>();
        byte[] from = { UccStateKeys.PAIRMISSING_PREFIX };
        byte[] to   = { (byte) (UccStateKeys.PAIRMISSING_PREFIX + 1) };
        store.scan(from, to, (key, value) -> {
            ByteBuffer buf = ByteBuffer.wrap(key, 1, 16);
            int sFile = buf.getInt();
            int sCol  = buf.getInt();
            int tFile = buf.getInt();
            int tCol  = buf.getInt();
            int num = UccStateKeys.decodeInt(value);
            result.put(new PairRef(sFile, sCol, tFile, tCol), num);
        });
        return result;
    }

    public static void logUccCandidates(TopicPartition tp, StateStore store) throws RocksDBException {
        byte[] from = { UccStateKeys.VIOLATION_PREFIX };
        byte[] to   = { (byte) (UccStateKeys.VIOLATION_PREFIX + 1) };

        List<String> uccs = new ArrayList<>();
        int[] total = {0};

        store.scan(from, to, (key, value) -> {
            total[0]++;
            if (UccStateKeys.decodeInt(value) == 0) {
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
    public static AggregatedUccPartitionData buildPartitionSummary(TopicPartition tp,
                                                                   Map<Long, Integer> violations,
                                                                   Map<PairRef, Integer> pairMissing) {
        Map<Integer, Map<Integer, Integer>> byFile = new HashMap<>();

        if (violations != null) {
            for (Map.Entry<Long, Integer> entry : violations.entrySet()) {
                long packed = entry.getKey();
                int fileId = UccStateKeys.unpackFileId(packed);
                int colId = UccStateKeys.unpackColumnId(packed);
                int count = entry.getValue();

                byFile.computeIfAbsent(fileId, k -> new HashMap<>())
                        .merge(colId, count, Integer::sum);
            }
        }

        AggregatedUccPartitionData.Builder builder = AggregatedUccPartitionData.newBuilder()
                .setPartitionId(tp.partition())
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

        // Add IND pairMissing snapshot
        if (pairMissing != null) {
            for (Map.Entry<PairRef, Integer> e : pairMissing.entrySet()) {
                PairRef pr = e.getKey();
                int num = e.getValue();
                builder.addIndSnapshot(IndPair.newBuilder()
                        .setSourceFileId(pr.srcFile())
                        .setSourceColumnId(pr.srcCol())
                        .setTargetFileId(pr.tgtFile())
                        .setTargetColumnId(pr.tgtCol())
                        .setNumber(num)
                        .build());
            }
        }

        return builder.build();
    }
}
