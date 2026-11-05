package com.linkmonitor.kafka.consumer.handler.fds;

import com.google.protobuf.InvalidProtocolBufferException;
import com.linkmonitor.kafka.consumer.LinkEventProto.FdRecord;
import com.linkmonitor.kafka.consumer.handler.common.TopicHandler;
import com.linkmonitor.kafka.consumer.store.WriteContext;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.rocksdb.RocksDBException;
import java.util.Map;

/**
 * Handles incoming FdRecord messages from the "debezium.fds" topic and
 * writes into two RocksDB buckets:
 *
 * Bucket 1 — FD Row Store (prefix 0x06):
 *   Only written when this message comes from the leftmost column in the row
 *   (i.e. lhsColId < every rhsColId). That one message already carries the full
 *   row left to right: lhsValue is col-A's value, and rhs = {B: ..., C: ...}.
 *   We store it once so we have a queryable tabular snapshot.
 *
 * Bucket 2 — FD Pair Violation Tracker (prefix 0x07):
 *   Written for EVERY message, for every (lhsColId -> rhsColId) directed pair.
 *   Tracks the first RHS value seen for each lhsValue, and counts how many
 *   subsequent rows had a different RHS value (= FD violations).
 *
 * Example — dataset:
 *   A, B, C
 *   s, c, v   → produces 3 FdRecords (one per column as LHS)
 *   s, c, x
 *   a, b, d
 *   s, c, y
 *
 * After processing, Bucket 2 for A->C will hold:
 *   lhsValue="s" → firstRhsVal="v", violationCount=2  (x and y violated)
 *   lhsValue="a" → firstRhsVal="d", violationCount=0
 */
public class FdsHandler extends TopicHandler<FdRecord> {

    @Override
    protected FdRecord parse(byte[] bytes) throws InvalidProtocolBufferException {
        return FdRecord.parseFrom(bytes);
    }

    @Override
    public void handle(ConsumerRecord<String, FdRecord> record, WriteContext ctx) {
        FdRecord msg = record.value();

        int    fileId   = msg.getFileId();
        int    lhsColId = msg.getLhsColumnId();
        String lhsValue = msg.getLhsValue();
        Map<Integer, String> rhsColumns = msg.getRhsColumnsMap();

        try {
            FdsWriteContext fds = new FdsWriteContext(ctx);

            if (msg.getIsDelete()) {
                fds.handleDelete(fileId, lhsColId, lhsValue, rhsColumns);
                return;
            }

            // --- Bucket 1: row snapshot ---
            // Only the leftmost column's message contains the full row left to right.
            // We detect "leftmost" by checking lhsColId < every rhs column id.
            if (isLeftmostColumn(lhsColId, rhsColumns)) {
                fds.putRow(fileId, lhsColId, lhsValue, rhsColumns);
            }

            // --- Bucket 2: directed pair violation tracking ---
            // Every message covers one LHS value vs. all other columns (RHS).
            // We update (lhsColId -> each rhsColId) for every rhs entry.
            for (Map.Entry<Integer, String> rhs : rhsColumns.entrySet()) {
                fds.updatePair(fileId, lhsColId, rhs.getKey(), lhsValue, rhs.getValue());
            }

        } catch (RocksDBException e) {
            throw new RuntimeException(
                    "FdsHandler: RocksDB write failed for file=" + fileId
                    + " lhsCol=" + lhsColId + " lhsVal=" + lhsValue, e);
        }
    }

    /**
     * Returns true if lhsColId is strictly less than every rhs column id.
     * This identifies the message from the leftmost column, which carries
     * the full row in natural left-to-right order.
     *
     * Example:
     *   lhsColId=1 (col A), rhsColIds={2, 3}  → 1 < 2 and 1 < 3 → true  → write Bucket 1
     *   lhsColId=2 (col B), rhsColIds={1, 3}  → 2 > 1            → false → skip Bucket 1
     *   lhsColId=3 (col C), rhsColIds={1, 2}  → 3 > 1            → false → skip Bucket 1
     */
    private boolean isLeftmostColumn(int lhsColId, Map<Integer, String> rhsColumns) {
        if (rhsColumns.isEmpty()) return false;
        for (int rhsColId : rhsColumns.keySet()) {
            if (lhsColId >= rhsColId) return false;
        }
        return true;
    }
}
