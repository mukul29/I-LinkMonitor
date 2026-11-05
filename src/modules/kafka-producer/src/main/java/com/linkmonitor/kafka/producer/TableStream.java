package com.linkmonitor.kafka.producer;

import org.apache.commons.csv.CSVFormat;
import org.apache.commons.csv.CSVParser;
import org.apache.commons.csv.CSVRecord;

import java.io.Closeable;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Lazily streams one workload CSV in fixed-size chunks, decoding the leading op column. */
class TableStream implements Closeable {

    /** Operation column written by the workload-generator module. */
    private static final String OP_COLUMN = "op";
    private static final String OP_INSERT = "i";
    private static final String OP_DELETE = "d";

    private static final CSVFormat CSV_FORMAT = CSVFormat.DEFAULT.builder()
            .setDelimiter(';')
            .setHeader()
            .setSkipHeaderRecord(true)
            .setQuote('"')
            .setTrim(true)
            .build();

    final String tableName;
    final String fileName;                  // e.g. "XYZ.csv" — what the master reports
    final int fileId;
    final Map<String, Integer> columnIds;   // header name -> column id (scoped per file, op excluded)
    int batchNum = 0;

    private final CSVParser parser;
    private final Iterator<CSVRecord> iterator;
    private final int batchSize;
    private int lineNo = 0;

    TableStream(Path csvPath, int fileId, int batchSize) throws IOException {
        this.fileName = csvPath.getFileName().toString();
        this.tableName = this.fileName.substring(0, this.fileName.length() - ".csv".length());
        this.fileId = fileId;
        this.parser = CSVParser.parse(csvPath, StandardCharsets.UTF_8, CSV_FORMAT);
        this.iterator = parser.iterator();
        this.batchSize = batchSize;

        // Ids stay 0-based over the *data* columns — the op column is transport
        // metadata and must never reach the master's catalog as a UCC candidate.
        Map<String, Integer> ids = new LinkedHashMap<>();
        boolean sawOpColumn = false;
        for (String header : parser.getHeaderNames()) {
            if (OP_COLUMN.equalsIgnoreCase(header)) {
                sawOpColumn = true;
                continue;
            }
            ids.put(header, ids.size());
        }
        if (!sawOpColumn) {
            parser.close();
            throw new IOException(csvPath + " has no '" + OP_COLUMN + "' column. The producer replays "
                    + "generated workloads — run the workload-generator module over the raw dataset first.");
        }
        this.columnIds = Collections.unmodifiableMap(ids);
    }

    List<Producer.CsvRow> nextBatch() {
        List<Producer.CsvRow> batch = new ArrayList<>(batchSize);
        while (iterator.hasNext() && batch.size() < batchSize) {
            CSVRecord rec = iterator.next();
            lineNo++;
            Map<String, String> data = new LinkedHashMap<>(rec.toMap());
            String op = data.remove(OP_COLUMN);
            batch.add(new Producer.CsvRow(lineNo, signOf(op), data));
        }
        return batch;
    }

    private int signOf(String op) {
        if (op != null) {
            if (OP_INSERT.equalsIgnoreCase(op)) return +1;
            if (OP_DELETE.equalsIgnoreCase(op)) return -1;
        }
        throw new IllegalStateException(String.format(
                "%s line %d: unknown operation '%s' (expected '%s' or '%s')",
                fileName, lineNo, op, OP_INSERT, OP_DELETE));
    }

    boolean hasMore() { return iterator.hasNext(); }

    @Override public void close() throws IOException { parser.close(); }
}
