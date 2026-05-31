package com.linkmonitor.kafka.producer.generator;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.linkmonitor.kafka.producer.model.CsvRow;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;

import java.util.*;

public class FdGenerator implements TopicGenerator {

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

        List<String> columns =
                new ArrayList<>(
                        batch.get(0).data().keySet()
                );

        List<Map<String, String>> detectedFds =
                new ArrayList<>();

        // Check all column pairs
        for (String lhs : columns) {

            for (String rhs : columns) {

                if (lhs.equals(rhs)) {
                    continue;
                }

                boolean validFd = true;

                Map<String, String> mapping =
                        new HashMap<>();

                for (CsvRow row : batch) {

                    String lhsValue =
                            row.data().get(lhs);

                    String rhsValue =
                            row.data().get(rhs);

                    if (mapping.containsKey(lhsValue)) {

                        String existingRhs =
                                mapping.get(lhsValue);

                        // FD violation
                        if (!Objects.equals(
                                existingRhs,
                                rhsValue
                        )) {

                            validFd = false;
                            break;
                        }

                    } else {

                        mapping.put(
                                lhsValue,
                                rhsValue
                        );
                    }
                }

                if (validFd) {

                    Map<String, String> fd =
                            new LinkedHashMap<>();

                    fd.put("lhs", lhs);
                    fd.put("rhs", rhs);

                    detectedFds.add(fd);
                }
            }
        }

        Map<String, Object> event =
                new LinkedHashMap<>();

        event.put("table", tableName);
        event.put("fds", detectedFds);

        producer.send(
                new ProducerRecord<>(
                        topic,
                        tableName,
                        JSON.writeValueAsString(event)
                )
        );

        producer.flush();

        System.out.printf(
                "[FD GENERATOR] %s -> %d FDs detected%n",
                tableName,
                detectedFds.size()
        );
    }
}