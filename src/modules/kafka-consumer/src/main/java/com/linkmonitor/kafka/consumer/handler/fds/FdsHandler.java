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
 * maintains two RocksDB buckets:
 *
 * Bucket 1 — FD Row Store (prefix 0x06):
 *   Only written when this message comes from the leftmost column in the row
 *   (i.e. lhsColId < every rhsColId). That one message already carries the full
 *   row left to right: lhsValue is col-A's value, and rhs = {B: ..., C: ...}.
 *   We store it once so we have a queryable tabular snapshot. Deleted when isDelete=true.
 *
 * Bucket 2 — Real-Time FD Validation Logic:
 *   Tracks pair counts (prefix 0x07), distinct targets (prefix 0x08), and violations (prefix 0x09)
 *   for every directed pair (A -> B) across inserts and deletes.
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
        boolean isDelete = msg.getIsDelete();
        int delta = isDelete ? -1 : 1;

        try {
            FdsWriteContext fds = ctx.fds();

            // --- Bucket 1: row snapshot ---
            // Only the leftmost column's message contains the full row left to right.
            // We detect "leftmost" by checking lhsColId < every rhs column id.
            if (isLeftmostColumn(lhsColId, rhsColumns)) {
                if (isDelete) {
                    fds.deleteRow(fileId, lhsColId, lhsValue);
                } else {
                    fds.putRow(fileId, lhsColId, lhsValue, rhsColumns);
                }
            }

            // --- Bucket 2: directed pair count & FD validation tracking ---
            // Every message covers one LHS value vs. all other columns (RHS).
            // Updates (lhsColId -> each rhsColId) per the real-time FD validation logic.
            for (Map.Entry<Integer, String> rhs : rhsColumns.entrySet()) {
                fds.updatePair(fileId, lhsColId, rhs.getKey(), lhsValue, rhs.getValue(), delta);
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
     */
    public static boolean isLeftmostColumn(int lhsColId, Map<Integer, String> rhsColumns) {
        if (rhsColumns.isEmpty()) return false;
        for (int rhsColId : rhsColumns.keySet()) {
            if (lhsColId >= rhsColId) return false;
        }
        return true;
    }
}
