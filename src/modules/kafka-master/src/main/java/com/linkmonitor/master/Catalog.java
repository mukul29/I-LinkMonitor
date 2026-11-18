package com.linkmonitor.master;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.LinkedHashMap;
import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;


/**
 * What the integer ids in the stream mean, as registered by the producer over
 * {@link CatalogServiceImpl}. Written once at producer startup, read on every
 * summary log, so a plain concurrent map is enough.
 */
public class Catalog {

    private final Map<Integer, FileEntry> files = new ConcurrentHashMap<>();
    private final List<Runnable> registeredListeners = new CopyOnWriteArrayList<>();
    // Empty until the producer registers.
    private volatile Set<MasterMessagesProto.DependencyKind> dependencies = Set.of();

    /**
     * Runs {@code listener} after every registration. Listeners run on the registering thread
     * before {@link #register} returns, so the producer's registration is acknowledged only
     * once they have finished.
     */
    void onRegistered(Runnable listener) {
        registeredListeners.add(listener);
    }

    void register(MasterMessagesProto.CatalogSnapshot snapshot) {
        for (MasterMessagesProto.FileMetadata file : snapshot.getFilesList()) {
            Map<Integer, String> columnNames = new LinkedHashMap<>();
            for (MasterMessagesProto.ColumnMetadata column : file.getColumnsList()) {
                columnNames.put(column.getColumnId(), column.getName());
            }
            files.put(file.getFileId(), new FileEntry(file.getFileName(), columnNames));
        }
        dependencies = profiledIn(snapshot);
        registeredListeners.forEach(Runnable::run);
    }

    /** The dependency types a snapshot asks for; none listed means all of them. */
    private static Set<MasterMessagesProto.DependencyKind> profiledIn(MasterMessagesProto.CatalogSnapshot snapshot) {
        Set<MasterMessagesProto.DependencyKind> requested = EnumSet.noneOf(MasterMessagesProto.DependencyKind.class);
        for (MasterMessagesProto.DependencyKind kind : snapshot.getDependenciesList()) {
            if (ALL_DEPENDENCIES.contains(kind)) {
                requested.add(kind);
            }
        }
        return requested.isEmpty() ? ALL_DEPENDENCIES : Collections.unmodifiableSet(requested);
    }

    private static final Set<MasterMessagesProto.DependencyKind> ALL_DEPENDENCIES = Collections.unmodifiableSet(
            EnumSet.of(MasterMessagesProto.DependencyKind.UCC,
                    MasterMessagesProto.DependencyKind.IND,
                    MasterMessagesProto.DependencyKind.FD));

    /** Whether this run discovers {@code kind}; false until the producer registers. */
    boolean profiles(MasterMessagesProto.DependencyKind kind) {
        return dependencies.contains(kind);
    }

    Set<MasterMessagesProto.DependencyKind> dependencies() {
        return dependencies;
    }

    MasterMessagesProto.CatalogSnapshot toSnapshot() {
        MasterMessagesProto.CatalogSnapshot.Builder builder = MasterMessagesProto.CatalogSnapshot.newBuilder();
        builder.setProducerId("");
        builder.addAllDependencies(dependencies);
        for (Map.Entry<Integer, FileEntry> e : files.entrySet()) {
            MasterMessagesProto.FileMetadata.Builder fb = MasterMessagesProto.FileMetadata.newBuilder()
                    .setFileId(e.getKey())
                    .setFileName(e.getValue().fileName());
            for (Map.Entry<Integer, String> col : e.getValue().columns().entrySet()) {
                fb.addColumns(MasterMessagesProto.ColumnMetadata.newBuilder()
                        .setColumnId(col.getKey())
                        .setName(col.getValue())
                        .build());
            }
            builder.addFiles(fb.build());
        }
        return builder.build();
    }

    boolean isEmpty() {
        return files.isEmpty();
    }

    List<ColumnRef> columns() {
        List<ColumnRef> result = new ArrayList<>();
        for (Map.Entry<Integer, FileEntry> file : files.entrySet()) {
            for (Integer columnId : file.getValue().columns().keySet()) {
                result.add(new ColumnRef(file.getKey(), columnId));
            }
        }
        Collections.sort(result);
        return result;
    }

    Map<Integer, FileEntry> files() {
        return files;
    }

    /** Falls back to the raw id when the producer hasn't registered (yet). */
    String fileName(int fileId) {
        FileEntry entry = files.get(fileId);
        return entry == null ? "file#" + fileId : entry.fileName();
    }

    String columnName(int fileId, int columnId) {
        FileEntry entry = files.get(fileId);
        String name = entry == null ? null : entry.columns().get(columnId);
        return name == null ? "col#" + columnId : name;
    }

    /** e.g. {@code "XYZ.csv, Age"}. */
    String label(int fileId, int columnId) {
        return fileName(fileId) + ":" + columnName(fileId, columnId);
    }
}
