package com.linkmonitor.master;

import com.linkmonitor.master.MasterMessagesProto;
import org.junit.Test;

import java.lang.reflect.Field;
import java.util.Map;

import static org.junit.Assert.assertEquals;

public class MasterAggregationTest {

    @Test
    public void testIndAggregationAcrossPartitions() throws Exception {
        MasterNode.Catalog catalog = new MasterNode.Catalog();
        MasterNode.PartitionSummaryServiceImpl svc = new MasterNode.PartitionSummaryServiceImpl(catalog);

        MasterMessagesProto.AggregatedUccPartitionData p1 = MasterMessagesProto.AggregatedUccPartitionData.newBuilder()
                .setPartitionId(1)
                .addIndSnapshot(MasterMessagesProto.IndPair.newBuilder()
                        .setSourceFileId(1).setSourceColumnId(1).setTargetFileId(1).setTargetColumnId(3).setNumber(0))
                .build();

        MasterMessagesProto.AggregatedUccPartitionData p2 = MasterMessagesProto.AggregatedUccPartitionData.newBuilder()
                .setPartitionId(2)
                .addIndSnapshot(MasterMessagesProto.IndPair.newBuilder()
                        .setSourceFileId(1).setSourceColumnId(1).setTargetFileId(1).setTargetColumnId(3).setNumber(1))
                .build();

        svc.reportPartitionSummary(p1, new io.grpc.stub.StreamObserver<MasterMessagesProto.Ack>() {
            @Override public void onNext(MasterMessagesProto.Ack value) {}
            @Override public void onError(Throwable t) {}
            @Override public void onCompleted() {}
        });

        svc.reportPartitionSummary(p2, new io.grpc.stub.StreamObserver<MasterMessagesProto.Ack>() {
            @Override public void onNext(MasterMessagesProto.Ack value) {}
            @Override public void onError(Throwable t) {}
            @Override public void onCompleted() {}
        });

        // reflectively access latestByPartition and verify aggregation
        Field f = MasterNode.PartitionSummaryServiceImpl.class.getDeclaredField("latestByPartition");
        f.setAccessible(true);
        @SuppressWarnings("unchecked")
        Map<Integer, MasterMessagesProto.AggregatedUccPartitionData> map = (Map<Integer, MasterMessagesProto.AggregatedUccPartitionData>) f.get(svc);
        assertEquals(2, map.size());

        // compute global sum for pair (1,1)->(1,3)
        int total = 0;
        for (MasterMessagesProto.AggregatedUccPartitionData ad : map.values()) {
            for (MasterMessagesProto.IndPair ip : ad.getIndSnapshotList()) {
                if (ip.getSourceFileId()==1 && ip.getSourceColumnId()==1 && ip.getTargetFileId()==1 && ip.getTargetColumnId()==3) {
                    total += ip.getNumber();
                }
            }
        }
        assertEquals(1, total);
    }
}
