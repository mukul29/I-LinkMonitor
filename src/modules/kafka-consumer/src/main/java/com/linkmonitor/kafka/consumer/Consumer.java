package com.linkmonitor.kafka.consumer;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;

import com.linkmonitor.kafka.consumer.LinkEventProto.LinkEvent;
import com.linkmonitor.kafka.consumer.serialization.LinkEventDeserializer;

import java.time.Duration;
import java.util.List;
import java.util.Properties;

public class Consumer {

    private static final String BOOTSTRAP_SERVERS = "localhost:9092";
    private static final String TOPIC = "link-events";
    private static final String GROUP_ID = "link-monitor-group";

    public static void main(String[] args) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, GROUP_ID);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, LinkEventDeserializer.class.getName());

        try (KafkaConsumer<String, LinkEvent> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of(TOPIC));
            System.out.printf("Consuming from topic '%s' (group=%s) — Ctrl+C to stop%n%n", TOPIC, GROUP_ID);

            while (true) {
                ConsumerRecords<String, LinkEvent> records = consumer.poll(Duration.ofMillis(500));
                records.forEach(r -> {
                    LinkEvent e = r.value();
                    System.out.printf(
                        "  recv  partition=%d  offset=%d  url=%s  status=%d  up=%b  responseMs=%d%s%n",
                        r.partition(), r.offset(),
                        e.getUrl(), e.getStatusCode(), e.getIsUp(), e.getResponseTimeMs(),
                        e.getErrorMessage().isEmpty() ? "" : "  error=" + e.getErrorMessage()
                    );
                });
            }
        }
    }
}
