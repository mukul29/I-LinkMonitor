package com.linkmonitor.kafka.producer.generator;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.linkmonitor.kafka.producer.model.CsvRow;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;

import java.util.*;

public class UccGenerator implements TopicGenerator {

    private static final ObjectMapper JSON =
            new ObjectMapper();

    @Override
    public void publish(
            KafkaProducer<String, String> producer,
            String topic,
            String tableName,
            List<CsvRow> batch
    ) throws Exception {

        if (batch.isEmpty()) {
            return;
        }

        // column -> distinct values
        Map<String, Set<String>> columnValues =
                new LinkedHashMap<>();

        // Initialize columns
        for (String columnName
                : batch.get(0).data().keySet()) {

            columnValues.put(
                    columnName,
                    new LinkedHashSet<>()
            );
        }

        // Collect distinct values
        for (CsvRow row : batch) {

            for (Map.Entry<String, String> entry
                    : row.data().entrySet()) {

                String columnName = entry.getKey();
                String value = entry.getValue();

                columnValues
                        .get(columnName)
                        .add(value);
            }
        }

        // Detect unique columns
        List<String> uniqueColumns =
                new ArrayList<>();

        int rowCount = batch.size();

        for (Map.Entry<String, Set<String>> entry
                : columnValues.entrySet()) {

            String columnName = entry.getKey();

            int distinctCount =
                    entry.getValue().size();

            if (distinctCount == rowCount) {
                uniqueColumns.add(columnName);
            }
        }

        // Build UCC event
        Map<String, Object> event =
                new LinkedHashMap<>();

        event.put("table", tableName);
        event.put("uniqueColumns", uniqueColumns);

        // Publish metadata event
        producer.send(
                new ProducerRecord<>(
                        topic,
                        tableName,
                        JSON.writeValueAsString(event)
                )
        );

        producer.flush();

        System.out.printf(
                "[UCC GENERATOR] %s -> %s%n",
                tableName,
                uniqueColumns
        );
    }
}