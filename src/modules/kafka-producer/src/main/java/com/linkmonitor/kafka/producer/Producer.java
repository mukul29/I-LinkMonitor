package com.linkmonitor.kafka.producer;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.serialization.StringSerializer;
import com.linkmonitor.kafka.producer.serialization.LinkEventSerializer;

import java.util.List;
import java.util.Properties;
import java.util.concurrent.ExecutionException;

public class Producer {

    private static final String BOOTSTRAP_SERVERS = "localhost:9092";
    private static final String TOPIC = "link-events";
    private static final int NUM_PARTITIONS = 4;

    private static final String[] SAMPLE_URLS = {
        "https://example.com",
        "https://api.example.com/health",
        "https://example.com/login",
        "https://example.com/dashboard",
    };

    public static void main(String[] args) throws InterruptedException {
        ensureTopic();

        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, LinkEventSerializer.class.getName());

        try (KafkaProducer<String, LinkEventProto.LinkEvent> producer = new KafkaProducer<>(props)) {
            System.out.printf("Producing to topic '%s' — Ctrl+C to stop%n%n", TOPIC);
            int count = 0;
            while (true) {
                String url = SAMPLE_URLS[count % NUM_PARTITIONS];
                LinkEventProto.LinkEvent event = LinkEventProto.LinkEvent.newBuilder()
                    .setUrl(url)
                    .setStatusCode(200)
                    .setResponseTimeMs(50 + (count % 200))
                    .setTimestampMs(System.currentTimeMillis())
                    .setIsUp(true)
                    .build();

                producer.send(
                    new ProducerRecord<>(TOPIC, url, event),
                    (meta, ex) -> {
                        if (ex != null) {
                            ex.printStackTrace();
                        } else {
                            System.out.printf("  sent  partition=%d  offset=%d  url=%s%n",
                                meta.partition(), meta.offset(), url);
                        }
                    }
                );
                count++;
                Thread.sleep(500);
            }
        }
    }

    private static void ensureTopic() {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
        try (AdminClient admin = AdminClient.create(props)) {
            admin.createTopics(List.of(new NewTopic(TOPIC, NUM_PARTITIONS, (short) 1))).all().get();
            System.out.printf("Created topic '%s' with %d partitions%n", TOPIC, NUM_PARTITIONS);
        } catch (ExecutionException e) {
            if (e.getCause() instanceof TopicExistsException) {
                System.out.printf("Topic '%s' already exists%n", TOPIC);
            } else {
                throw new RuntimeException(e);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException(e);
        }
    }
}
