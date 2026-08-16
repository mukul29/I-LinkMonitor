package com.linkmonitor.kafka.producer;

import org.apache.commons.csv.CSVFormat;
import org.apache.commons.csv.CSVParser;
import org.apache.commons.csv.CSVRecord;

import java.io.Closeable;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;

/** Lazily streams one CSV in fixed-size chunks; carries the table's DeletePool state. */
class TableStream implements Closeable {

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
    final Map<String, Integer> columnIds;   // header name -> column id (scoped per file)
    final Producer.DeletePool pool;
    int batchNum = 0;

    private final CSVParser parser;
    private final Iterator<CSVRecord> iterator;
    private final int batchSize;
    private int lineNo = 0;

    TableStream(Path csvPath, int fileId, int batchSize, long seed) throws IOException {
        this.fileName = csvPath.getFileName().toString();
        this.tableName = this.fileName.substring(0, this.fileName.length() - ".csv".length());
        this.fileId = fileId;
        this.parser = CSVParser.parse(csvPath, StandardCharsets.UTF_8, CSV_FORMAT);
        this.iterator = parser.iterator();
        this.columnIds = parser.getHeaderMap();   // header -> 0-based column index
        this.batchSize = batchSize;
        this.pool = new Producer.DeletePool(new Random(seed));
    }

    List<Producer.CsvRow> nextBatch() {
        List<Producer.CsvRow> batch = new ArrayList<>(batchSize);
        while (iterator.hasNext() && batch.size() < batchSize) {
            CSVRecord rec = iterator.next();
            lineNo++;
            batch.add(new Producer.CsvRow(lineNo, new LinkedHashMap<>(rec.toMap())));
        }
        return batch;
    }

    boolean hasMore() { return iterator.hasNext(); }

    @Override public void close() throws IOException { parser.close(); }
}
