package com.linkmonitor.kafka.consumer;

import com.linkmonitor.kafka.consumer.MasterCatalogProto.CatalogSnapshot;
import com.google.protobuf.Empty;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;

/**
 * Consumer-side client to fetch the catalog from the master.
 */
public class CatalogClient {

    private static final int  MAX_ATTEMPTS   = 5;
    private static final long RETRY_DELAY_MS = 1_000;

    private final ManagedChannel channel;
    private final CatalogServiceGrpc.CatalogServiceBlockingStub blockingStub;

    public CatalogClient(String host, int port) {
        this.channel = ManagedChannelBuilder.forAddress(host, port)
                .usePlaintext()
                .build();
        this.blockingStub = CatalogServiceGrpc.newBlockingStub(channel);
    }

    public CatalogSnapshot getCatalog() {
        for (int attempt = 1; ; attempt++) {
            try {
                CatalogSnapshot snap = blockingStub.getCatalog(Empty.getDefaultInstance());
                if (snap.getFilesCount() > 0) {
                    System.out.printf("[consumer] fetched catalog: %d file(s)%n", snap.getFilesCount());
                    return snap;
                }
                System.err.println("[consumer] master returned empty catalog — retrying");
            } catch (Exception e) {
                System.err.printf("[consumer] getCatalog attempt %d failed: %s%n", attempt, e.getMessage());
            }
            try { Thread.sleep(RETRY_DELAY_MS * Math.min(attempt, 8)); } catch (InterruptedException ie) { Thread.currentThread().interrupt(); break; }
        }
        return CatalogSnapshot.getDefaultInstance();
    }

    public void closeQuietly() {
        try { channel.shutdownNow(); } catch (Exception ignored) {}
    }
}
