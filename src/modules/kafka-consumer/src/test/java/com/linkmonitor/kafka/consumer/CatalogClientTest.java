package com.linkmonitor.kafka.consumer;

import com.google.protobuf.Empty;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.stub.StreamObserver;
import org.junit.Test;

import static org.junit.Assert.assertEquals;

public class CatalogClientTest {

    static class TestCatalogService extends CatalogServiceGrpc.CatalogServiceImplBase {
        @Override
        public void getCatalog(Empty request, io.grpc.stub.StreamObserver<MasterCatalogProto.CatalogSnapshot> responseObserver) {
            MasterCatalogProto.FileMetadata file = MasterCatalogProto.FileMetadata.newBuilder()
                    .setFileId(1)
                    .setFileName("f1")
                    .addColumns(MasterCatalogProto.ColumnMetadata.newBuilder().setColumnId(1).setName("c1").build())
                    .build();
            MasterCatalogProto.CatalogSnapshot snap = MasterCatalogProto.CatalogSnapshot.newBuilder()
                    .setProducerId("test")
                    .addFiles(file)
                    .build();
            responseObserver.onNext(snap);
            responseObserver.onCompleted();
        }
    }

    @Test
    public void testGetCatalogFromServer() throws Exception {
        Server server = ServerBuilder.forPort(0)
                .addService(new TestCatalogService())
                .build()
                .start();
        int port = server.getPort();
        CatalogClient client = new CatalogClient("localhost", port);
        try {
            var snap = client.getCatalog();
            assertEquals(1, snap.getFilesCount());
            assertEquals(1, snap.getFiles(0).getColumnsCount());
        } finally {
            client.closeQuietly();
            server.shutdownNow();
        }
    }
}
