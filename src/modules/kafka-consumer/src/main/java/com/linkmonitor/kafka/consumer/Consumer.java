package com.linkmonitor.kafka.consumer;

import com.linkmonitor.kafka.consumer.handler.HandlerFactory;
import com.linkmonitor.kafka.consumer.handler.TopicHandler;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.time.Duration;
import java.util.List;
import java.util.Properties;

public class Consumer {

    private static final String BOOTSTRAP_SERVERS = "localhost:9092";
    private static final List<String> TOPICS = List.of("debezium.inds", "debezium.uccs", "debezium.fds");
    private static final String GROUP_ID = "link-monitor-group";

    public static void main(String[] args) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, GROUP_ID);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(TOPICS);
            System.out.printf("Consuming from %s (group=%s) — Ctrl+C to stop%n%n", TOPICS, GROUP_ID);

            while (!Thread.currentThread().isInterrupted()) {

                ConsumerRecords<String, String> records =
                        consumer.poll(Duration.ofMillis(500));

                records.forEach(record -> {

                    TopicHandler handler =
                            HandlerFactory.getHandler(record.topic());

                    if (handler != null) {
                        handler.handle(record);
                    } else {
                        System.out.println(
                                "No handler found for topic: " + record.topic()
                        );
                    }
                });
            }
        }
    }
}
