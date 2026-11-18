package com.linkmonitor.master;

import io.grpc.stub.StreamObserver;
import com.google.protobuf.Empty;


public class CatalogServiceImpl extends CatalogServiceGrpc.CatalogServiceImplBase {
    private final Catalog catalog;

    CatalogServiceImpl(Catalog catalog) {
        this.catalog = catalog;
    }

    @Override
    public void registerCatalog(
            MasterMessagesProto.CatalogSnapshot request,
            StreamObserver<MasterMessagesProto.Ack> responseObserver) {

        catalog.register(request);
        System.out.println("[master] catalog registered by " + request.getProducerId()
                + " — " + request.getFilesCount() + " file(s), profiling " + catalog.dependencies());
        for (MasterMessagesProto.FileMetadata file : request.getFilesList()) {
            System.out.println("  file=" + file.getFileId() + " -> " + file.getFileName()
                    + " (" + file.getColumnsCount() + " columns)");
        }

        MasterMessagesProto.Ack ack = MasterMessagesProto.Ack.newBuilder()
                .setAccepted(true)
                .setMessage("catalog recorded")
                .build();

        responseObserver.onNext(ack);
        responseObserver.onCompleted();
    }

    @Override
    public void getCatalog(
            Empty request,
            StreamObserver<MasterMessagesProto.CatalogSnapshot> responseObserver) {
        MasterMessagesProto.CatalogSnapshot snap = catalog.toSnapshot();
        responseObserver.onNext(snap);
        responseObserver.onCompleted();
    }
}
