package com.linkmonitor.kafka.producer;

/** Dependency types a run can discover; chosen with {@code --dependencies}. */
public enum DependencyKind {
    UCC, IND, FD;

    /** The same kind in the catalog sent to the master. */
    MasterCatalogProto.DependencyKind toProto() {
        return MasterCatalogProto.DependencyKind.valueOf(name());
    }
}
