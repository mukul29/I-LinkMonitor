package com.linkmonitor.kafka.consumer.handler.fds;

import com.google.protobuf.InvalidProtocolBufferException;
import com.linkmonitor.kafka.consumer.LinkEventProto.FdRecord;
import com.linkmonitor.kafka.consumer.handler.common.TopicHandler;
import com.linkmonitor.kafka.consumer.store.WriteContext;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.rocksdb.RocksDBException;

import java.util.Map;

/**
 * Handles incoming FdRecord messages from the "debezium.fds" topic and maintains
 * a single RocksDB bucket of co-occurrence counts (prefix 0x06).
 *
 * For every message, for every directed pair (lhsColId -> rhsColId), we store:
 *   Key:   [fileId, lhsColId, rhsColId, lhsValue]
 *   Value: { rhsValue -> count_of_rows_with_this_combination }
 *
 * On insert (isDelete=false): increment count for each (rhsColId, rhsValue) pair.
 * On delete (isDelete=true):  decrement count, remove entry if 0, delete key if map empty.
 *
 * Example — dataset xyz.csv:
 *   A, B, C
 *   s, x, i      → inserts: A->B: s:{x:1}, A->C: s:{i:1}, B->A: x:{s:1}, ...
 *   s, x, u      → inserts: A->B: s:{x:2}, A->C: s:{i:1, u:1}, ...
 *   d, y, a      → inserts: A->B: d:{y:1}, A->C: d:{a:1}, ...
 *   d, h, a      → inserts: A->B: d:{y:1, h:1}, A->C: d:{a:2}, ...
 *   s, x, j      → inserts: A->B: s:{x:3}, A->C: s:{i:1, u:1, j:1}, ...
 *
 * FD check: A->B for "s" → map = {x:3} → size=1 → VALID
 *           A->C for "s" → map = {i:1, u:1, j:1} → size=3 → VIOLATED
 *           A->B for "d" → map = {y:1, h:1} → size=2 → VIOLATED
 */
public class FdsHandler extends TopicHandler<FdRecord> {

    @Override
    protected FdRecord parse(byte[] bytes) throws InvalidProtocolBufferException {
        return FdRecord.parseFrom(bytes);
    }

    @Override
    public void handle(ConsumerRecord<String, FdRecord> record, WriteContext ctx) {
        FdRecord msg = record.value();

        int fileId = msg.getFileId();
        int lhsColId = msg.getLhsColumnId();
        String lhsValue = msg.getLhsValue();
        boolean isDelete = msg.getIsDelete();
        Map<Integer, String> rhsColumns = msg.getRhsColumnsMap();

        try {
            FdsWriteContext fds = new FdsWriteContext(ctx);

            // For each RHS column in this message, update the co-occurrence count map
            for (Map.Entry<Integer, String> rhs : rhsColumns.entrySet()) {
                int rhsColId = rhs.getKey();
                String rhsValue = rhs.getValue();

                if (isDelete) {
                    fds.recordDelete(fileId, lhsColId, rhsColId, lhsValue, rhsValue);
                } else {
                    fds.recordInsert(fileId, lhsColId, rhsColId, lhsValue, rhsValue);
                }
            }

        } catch (RocksDBException e) {
            throw new RuntimeException(
                    "FdsHandler: RocksDB write failed for file=" + fileId
                    + " lhsCol=" + lhsColId + " lhsVal=" + lhsValue, e);
        }
    }
}
