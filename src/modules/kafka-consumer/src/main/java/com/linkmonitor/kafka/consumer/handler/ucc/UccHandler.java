package com.linkmonitor.kafka.consumer.handler.ucc;

import com.google.protobuf.InvalidProtocolBufferException;
import com.linkmonitor.kafka.consumer.LinkEventProto.InvertedIndexDelta;
import com.linkmonitor.kafka.consumer.MasterPartitionProto.AggregatedUccPartitionData;
import com.linkmonitor.kafka.consumer.MasterPartitionProto.ColumnViolation;
import com.linkmonitor.kafka.consumer.MasterPartitionProto.FileViolationSummary;
import com.linkmonitor.kafka.consumer.MasterPartitionProto.IndPair;
import com.linkmonitor.kafka.consumer.handler.common.TopicHandler;
import com.linkmonitor.kafka.consumer.handler.common.UccStateKeys;
import com.linkmonitor.kafka.consumer.handler.ind.IndHandler.PairRef;
import com.linkmonitor.kafka.consumer.store.FrequencyTransition;
import com.linkmonitor.kafka.consumer.store.StateStore;
import com.linkmonitor.kafka.consumer.store.WriteContext;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.rocksdb.RocksDBException;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

public class UccHandler extends TopicHandler<InvertedIndexDelta> {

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

    public static void logUccCandidates(TopicPartition tp, StateStore store) throws RocksDBException {
        byte[] from = {UccStateKeys.VIOLATION_PREFIX};
        byte[] to   = {(byte) (UccStateKeys.VIOLATION_PREFIX + 1)};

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

        for (Map.Entry<Long, Integer> entry : violations.entrySet()) {
            long packed = entry.getKey();
            int fileId = UccStateKeys.unpackFileId(packed);
            int colId = UccStateKeys.unpackColumnId(packed);
            int count = entry.getValue();

            // if (count <= 0) continue;

            byFile.computeIfAbsent(fileId, k -> new HashMap<>())
                    .merge(colId, count, Integer::sum);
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

    @Override
    protected InvertedIndexDelta parse(byte[] bytes) throws InvalidProtocolBufferException {
        return InvertedIndexDelta.parseFrom(bytes);
    }

    @Override
    public void handle(ConsumerRecord<String, InvertedIndexDelta> record, WriteContext ctx) {
        InvertedIndexDelta msg = record.value();
        int fileId = msg.getFileId();
        String value = msg.getValue();
        Map<Long, Integer> violations = ctx.violations();

        for (Map.Entry<Integer, Integer> entry : msg.getColumnDeltasMap().entrySet()) {
            int columnId = entry.getKey();
            int delta = entry.getValue();

            byte[] countKey = UccStateKeys.countKey(fileId, columnId, value);
            long packed = UccStateKeys.packId(fileId, columnId);

            try {
                // The authoritative frequency has already been updated by FrequencyProcessor and
                // recorded into the WriteContext. Consume that recorded transition instead of
                // reading and updating the count again.
                FrequencyTransition t = Objects.requireNonNull(ctx.getTransition(countKey),
                        "Expected FrequencyTransition for count key");

                int oldCount = t.oldCount;
                int newCount = t.newCount;

                Integer current = violations.get(packed);
                int oldViolations = current == null ? 0 : current;
                int newViolations = oldViolations;

                // A violation exists when count > 1 (same value seen in >1 row for this column).
                if (oldCount <= 1 && newCount > 1) {
                    newViolations++;
                } else if (oldCount > 1 && newCount <= 1) {
                    newViolations--;
                }

                // Only write the v: key when it actually changes — most deltas don't cross
                // the 1<->2 boundary, so the WriteBatch stays smaller.
                if (newViolations != oldViolations || current == null) {
                    violations.put(packed, newViolations);
                    ctx.put(UccStateKeys.violationKey(fileId, columnId),
                            UccStateKeys.encodeInt(newViolations));
                }

            } catch (RocksDBException e) {
                throw new RuntimeException(
                        "Failed to update UCC state for file=" + fileId + " col=" + columnId, e);
            }
        }
    }
}
