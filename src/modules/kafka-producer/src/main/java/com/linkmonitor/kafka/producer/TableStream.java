package com.linkmonitor.kafka.producer;

import org.apache.commons.csv.CSVFormat;
import org.apache.commons.csv.CSVParser;
import org.apache.commons.csv.CSVRecord;
import com.linkmonitor.kafka.producer.model.CsvRow;

import java.io.Closeable;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
//import java.util.Map;
//import java.util.Random;

/** Lazily streams one CSV in fixed-size chunks; carries per-topic DeletePool state. */
class TableStream implements Closeable {

    private static final CSVFormat CSV_FORMAT = CSVFormat.DEFAULT.builder()
            .setDelimiter(';')
            .setHeader()
            .setSkipHeaderRecord(true)
            .setQuote('"')
            .setTrim(true)
            .build();

    final String tableName;
//    final Map<String, Producer.DeletePool> pools = new LinkedHashMap<>();
    int batchNum = 0;

    private final CSVParser parser;
    private final Iterator<CSVRecord> iterator;
    private final int batchSize;
    private int lineNo = 0;

    TableStream(Path csvPath, String[] topics, int batchSize, long seed) throws IOException {
        String fileName = csvPath.getFileName().toString();
        this.tableName = fileName.substring(0, fileName.length() - ".csv".length());
        this.parser = CSVParser.parse(csvPath, StandardCharsets.UTF_8, CSV_FORMAT);
        this.iterator = parser.iterator();
        this.batchSize = batchSize;
//        for (String topic : topics) pools.put(topic, new Producer.DeletePool(new Random(seed)));
    }

    List<CsvRow> nextBatch() {
        List<CsvRow> batch = new ArrayList<>(batchSize);
        while (iterator.hasNext() && batch.size() < batchSize) {
            CSVRecord rec = iterator.next();
            lineNo++;
            batch.add(new CsvRow(lineNo, new LinkedHashMap<>(rec.toMap())));
        }
        return batch;
    }

    boolean hasMore() { return iterator.hasNext(); }

    @Override public void close() throws IOException { parser.close(); }
}
