package com.linkmonitor.master;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.LinkedHashMap;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;


/**
 * What the integer ids in the stream mean, as registered by the producer over
 * {@link CatalogServiceImpl}. Written once at producer startup, read on every
 * summary log, so a plain concurrent map is enough.
 */
public class Catalog {

    private final Map<Integer, FileEntry> files = new ConcurrentHashMap<>();
    private final List<Runnable> registeredListeners = new CopyOnWriteArrayList<>();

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
        registeredListeners.forEach(Runnable::run);
    }

    MasterMessagesProto.CatalogSnapshot toSnapshot() {
        MasterMessagesProto.CatalogSnapshot.Builder builder = MasterMessagesProto.CatalogSnapshot.newBuilder();
        builder.setProducerId("");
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
