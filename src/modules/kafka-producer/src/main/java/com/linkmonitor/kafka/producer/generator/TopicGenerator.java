package com.linkmonitor.kafka.producer.generator;

import com.linkmonitor.kafka.producer.Producer;
import com.linkmonitor.kafka.producer.model.CsvRow;
import org.apache.kafka.clients.producer.KafkaProducer;

import java.util.List;

public interface TopicGenerator {

    void publish(
            KafkaProducer<String, String> producer,
            String topic,
            String tableName,
            List<CsvRow> batch
    ) throws Exception;
}