package com.linkmonitor.kafka.consumer;

import com.google.protobuf.Empty;
import com.linkmonitor.kafka.consumer.MasterCatalogProto.CatalogSnapshot;
import com.linkmonitor.kafka.consumer.MasterCatalogProto.DependencyKind;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.StatusRuntimeException;

import java.util.Collections;
import java.util.EnumSet;
import java.util.Set;

/**
 * Asks the master which dependency types this run profiles. The producer registers that choice
 * along with the catalog, so this waits until the catalog is there.
 */
final class CatalogClient {

    private static final long RETRY_DELAY_MS = 1_000;
    private static final long LOG_INTERVAL_MS = 10_000;

    private static final Set<DependencyKind> ALL_DEPENDENCIES =
            Collections.unmodifiableSet(EnumSet.of(DependencyKind.UCC, DependencyKind.IND, DependencyKind.FD));

    private CatalogClient() {}

    /** Blocks until the master has a catalog, then returns the dependency types the run profiles. */
    static Set<DependencyKind> awaitProfiledDependencies(String host, int port) throws InterruptedException {
        ManagedChannel channel = ManagedChannelBuilder.forAddress(host, port).usePlaintext().build();
        try {
            CatalogServiceGrpc.CatalogServiceBlockingStub stub = CatalogServiceGrpc.newBlockingStub(channel);
            long lastLog = 0;
            while (true) {
                String waitingFor;
                try {
                    CatalogSnapshot catalog = stub.getCatalog(Empty.getDefaultInstance());
                    if (catalog.getFilesCount() > 0) {
                        return profiledIn(catalog);
                    }
                    waitingFor = "the producer to register the catalog with the master";
                } catch (StatusRuntimeException e) {
                    waitingFor = "the master at " + host + ":" + port + " (" + e.getStatus().getCode() + ")";
                }

                long now = System.currentTimeMillis();
                if (now - lastLog >= LOG_INTERVAL_MS) {
                    System.out.println("[consumer] waiting for " + waitingFor);
                    lastLog = now;
                }
                Thread.sleep(RETRY_DELAY_MS);
            }
        } finally {
            channel.shutdownNow();
        }
    }

    /** The dependency types a catalog asks for; none listed means all of them, as on the master. */
    private static Set<DependencyKind> profiledIn(CatalogSnapshot catalog) {
        Set<DependencyKind> requested = EnumSet.noneOf(DependencyKind.class);
        for (DependencyKind kind : catalog.getDependenciesList()) {
            if (ALL_DEPENDENCIES.contains(kind)) {
                requested.add(kind);
            }
        }
        return requested.isEmpty() ? ALL_DEPENDENCIES : Collections.unmodifiableSet(requested);
    }
}
