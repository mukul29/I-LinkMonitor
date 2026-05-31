package com.linkmonitor.kafka.producer.generator;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.linkmonitor.kafka.producer.model.CsvRow;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;

import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

public class IndGenerator implements TopicGenerator {

    private static final ObjectMapper JSON = new ObjectMapper();

    @Override
    public void publish(
            KafkaProducer<String, String> producer,
            String topic,
            String tableName,
            List<CsvRow> batch
    ) throws Exception {

        Map<String, Set<String>> valueLocations =
                new LinkedHashMap<>();

        // Build:
        // value -> [table.csv:column]
        for (CsvRow row : batch) {

            for (Map.Entry<String, String> entry
                    : row.data().entrySet()) {

                String columnName = entry.getKey();
                String value = entry.getValue();

                if (value == null || value.isBlank()) {
                    continue;
                }

                String location =
                        tableName + ".csv:" + columnName;

                valueLocations
                        .computeIfAbsent(
                                value,
                                k -> new LinkedHashSet<>()
                        )
                        .add(location);
            }
        }

        // Publish IND events
        for (Map.Entry<String, Set<String>> entry
                : valueLocations.entrySet()) {

            Map<String, Object> event =
                    new LinkedHashMap<>();

            event.put("value", entry.getKey());
            event.put("locations", entry.getValue());

            producer.send(
                    new ProducerRecord<>(
                            topic,
                            entry.getKey(),
                            JSON.writeValueAsString(event)
                    )
            );
        }

        producer.flush();

        System.out.printf(
                "[IND GENERATOR] Published %d IND events from %s%n",
                valueLocations.size(),
                tableName
        );
    }
}