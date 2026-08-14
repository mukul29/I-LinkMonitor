package com.linkmonitor.kafka.consumer;

import com.linkmonitor.kafka.consumer.MasterPartitionProto.AggregatedUccPartitionData;
import com.linkmonitor.kafka.consumer.MasterPartitionProto.Ack;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;

public class PartitionSummaryClient {
    private final ManagedChannel channel;
    private final PartitionSummaryServiceGrpc.PartitionSummaryServiceBlockingStub blockingStub;

    public PartitionSummaryClient(String host, int port) {
        this.channel = ManagedChannelBuilder.forAddress(host, port)
                .usePlaintext()
                .build();
        this.blockingStub = PartitionSummaryServiceGrpc.newBlockingStub(channel);
    }

    public void report(AggregatedUccPartitionData summary) {
        try {
            Ack ack = blockingStub.reportPartitionSummary(summary);
            if (!ack.getAccepted()) {
                System.err.println("[worker] master rejected summary: " + ack.getMessage());
            }
        } catch (Exception e) {
            System.err.println("[worker] failed to send partition summary to master: " + e.getMessage());
        }
    }

    public void closeQuietly() {
        try {
            channel.shutdownNow();
        } catch (Exception ignored) {
            // no-op
        }
    }
}
