package com.linkmonitor.kafka.producer;

import com.linkmonitor.kafka.producer.MasterCatalogProto.Ack;
import com.linkmonitor.kafka.producer.MasterCatalogProto.CatalogSnapshot;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;

/**
 * Registers the producer's file/column names with the master node.
 *
 * The Kafka stream only carries integer ids, and the producer is the only
 * component that ever reads the CSV headers. The master needs the catalog to
 * name files and columns, and to build its candidate dependencies.
 */
public class CatalogClient {

    /** The master may still be booting when the producer starts. */
    private static final int  MAX_ATTEMPTS   = 3;
    private static final long RETRY_DELAY_MS = 1_000;

    private final ManagedChannel channel;
    private final CatalogServiceGrpc.CatalogServiceBlockingStub blockingStub;

    public CatalogClient(String host, int port) {
        this.channel = ManagedChannelBuilder.forAddress(host, port)
                .usePlaintext()
                .build();
        this.blockingStub = CatalogServiceGrpc.newBlockingStub(channel);
    }

    /**
     * Retries connection failures up to {@link #MAX_ATTEMPTS} times; a rejection is final.
     * Failures are reported here, and the caller decides whether to carry on.
     *
     * @return true if the master accepted the catalog
     */
    public boolean register(CatalogSnapshot snapshot) {
        for (int attempt = 1; attempt <= MAX_ATTEMPTS; attempt++) {
            try {
                Ack ack = blockingStub.registerCatalog(snapshot);
                if (ack.getAccepted()) {
                    System.out.printf("[producer] catalog registered with master: %d file(s)%n",
                            snapshot.getFilesCount());
                    return true;
                }
                System.err.println("[producer] master rejected catalog: " + ack.getMessage());
                return false;
            } catch (Exception e) {
                System.err.printf("[producer] catalog registration attempt %d/%d failed: %s%n",
                        attempt, MAX_ATTEMPTS, e.getMessage());
                if (attempt == MAX_ATTEMPTS) break;
                try {
                    Thread.sleep(RETRY_DELAY_MS);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
        }

        System.err.println("[producer] catalog registration failed after " + MAX_ATTEMPTS + " attempt(s)");
        return false;
    }

    public void closeQuietly() {
        try {
            channel.shutdownNow();
        } catch (Exception ignored) {
            // no-op
        }
    }
}
