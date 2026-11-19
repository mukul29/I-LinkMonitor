package com.linkmonitor.kafka.consumer.handler.fds;

import com.google.protobuf.InvalidProtocolBufferException;
import com.linkmonitor.kafka.consumer.LinkEventProto.FdRecord;
import com.linkmonitor.kafka.consumer.handler.common.TopicHandler;
import com.linkmonitor.kafka.consumer.store.WriteContext;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.rocksdb.RocksDBException;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * Handles FdRecord messages from the "debezium.fds" topic. Each message is one row seen from
 * one left-hand column: its lhsValue plus the row's value in every other column. For every
 * directed pair (lhsColId -> rhsColId) the row adds or removes one occurrence of
 * (lhsValue, rhsValue); {@link FdsWriteContext} keeps the counts and the FD violations.
 *
 * Example — dataset xyz.csv, FD candidate A -> B:
 *   s, x   → (s, x) seen once; s maps to 1 B value
 *   s, x   → (s, x) seen twice; still 1 B value
 *   s, y   → (s, y) seen once; s maps to 2 B values → A -> B violated for "s"
 */
public class FdsHandler extends TopicHandler<FdRecord> {

    @Override
    protected FdRecord parse(byte[] bytes) throws InvalidProtocolBufferException {
        return FdRecord.parseFrom(bytes);
    }

    /**
     * Looks up every pair and distinct count the poll's records can touch, in one RocksDB call.
     * Most pairs in a poll are new, so their distinct counts are needed too and are fetched up
     * front rather than in a second round.
     */
    @Override
    public void prepareBatch(List<ConsumerRecord<String, byte[]>> records, WriteContext ctx) {
        List<byte[]> keys = new ArrayList<>();
        for (ConsumerRecord<String, byte[]> record : records) {
            FdRecord msg;
            try {
                msg = FdRecord.parseFrom(record.value());
            } catch (InvalidProtocolBufferException e) {
                continue;   // dispatch() reports it when the record is handled
            }
            for (Map.Entry<Integer, String> rhs : msg.getRhsColumnsMap().entrySet()) {
                keys.add(FdsKeys.pairKey(msg.getFileId(), msg.getLhsColumnId(), rhs.getKey(),
                        msg.getLhsValue(), rhs.getValue()));
                keys.add(FdsKeys.distinctKey(msg.getFileId(), msg.getLhsColumnId(), rhs.getKey(),
                        msg.getLhsValue()));
            }
        }
        try {
            ctx.fds().prefetch(keys);
        } catch (RocksDBException e) {
            throw new RuntimeException("FdsHandler: RocksDB prefetch failed", e);
        }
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
            FdsWriteContext fds = ctx.fds();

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
