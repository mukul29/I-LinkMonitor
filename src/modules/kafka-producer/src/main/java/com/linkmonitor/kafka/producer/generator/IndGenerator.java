package com.linkmonitor.kafka.producer.generator;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.linkmonitor.kafka.producer.Producer;
import com.linkmonitor.kafka.producer.model.CsvRow;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;

import java.util.List;

public class IndGenerator implements TopicGenerator {

    private static final ObjectMapper JSON = new ObjectMapper();

    @Override
    public void publish(
            KafkaProducer<String, String> producer,
            String topic,
            String tableName,
            List<CsvRow> batch
    ) throws Exception {

        for (CsvRow row : batch) {

            String key =
                    row.data().values().iterator().next();

            producer.send(
                    new ProducerRecord<>(
                            topic,
                            key,
                            JSON.writeValueAsString(row.data())
                    )
            );
        }

        producer.flush();
    }
}