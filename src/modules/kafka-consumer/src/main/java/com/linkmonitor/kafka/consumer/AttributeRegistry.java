package com.linkmonitor.kafka.consumer;

import com.linkmonitor.kafka.consumer.MasterCatalogProto.CatalogSnapshot;
import com.linkmonitor.kafka.consumer.MasterCatalogProto.FileMetadata;

import java.util.*;

/**
 * In-memory immutable registry of all attributes (fileId, columnId) as reported by the producer.
 */
public final class AttributeRegistry {

    public static final class Attribute {
        public final int fileId;
        public final int columnId;
        public final String fileName;
        public final String columnName;

        public Attribute(int fileId, int columnId, String fileName, String columnName) {
            this.fileId = fileId; this.columnId = columnId; this.fileName = fileName; this.columnName = columnName;
        }
    }

    private final List<Attribute> attributes;
    private final Map<Integer, List<Integer>> byFile;

    private AttributeRegistry(List<Attribute> attributes) {
        this.attributes = Collections.unmodifiableList(attributes);
        Map<Integer, List<Integer>> m = new HashMap<>();
        for (Attribute a : attributes) m.computeIfAbsent(a.fileId, k -> new ArrayList<>()).add(a.columnId);
        this.byFile = new HashMap<>();
        for (Map.Entry<Integer, List<Integer>> e : m.entrySet()) this.byFile.put(e.getKey(), Collections.unmodifiableList(e.getValue()));
    }

    public static AttributeRegistry fromCatalog(CatalogSnapshot snap) {
        List<Attribute> attrs = new ArrayList<>();
        for (FileMetadata f : snap.getFilesList()) {
            for (var c : f.getColumnsList()) {
                attrs.add(new Attribute(f.getFileId(), c.getColumnId(), f.getFileName(), c.getName()));
            }
        }
        return new AttributeRegistry(attrs);
    }

    public List<Attribute> allAttributes() { return attributes; }

    public static long pack(int fileId, int colId) { return ((long) fileId << 32) | (colId & 0xFFFFFFFFL); }
}
