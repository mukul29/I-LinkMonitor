package com.linkmonitor.kafka.consumer;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.time.Duration;
import java.util.List;
import java.util.Properties;

public class MasterNode {
    private static final String BOOTSTRAP_SERVERS = "localhost:9092";
    private static final String TOPIC = "ucc.partition.summary";
    private static final String GROUP_ID = "ucc-master-group";

    public static void main(String[] args) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, GROUP_ID);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");

        try (KafkaConsumer<String, byte[]> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of(TOPIC));
            System.out.println("[master] listening for partition summaries on " + TOPIC);

            while (true) {
                ConsumerRecords<String, byte[]> records = consumer.poll(Duration.ofSeconds(2));
                for (ConsumerRecord<String, byte[]> record : records) {
                    try {
                        MasterPartitionProto.AggregatedUccPartitionData msg =
                                MasterPartitionProto.AggregatedUccPartitionData.parseFrom(record.value());

                        System.out.println("[master] received summary for partition " + msg.getPartitionId());
                        for (int i = 0; i < msg.getSnapshotCount(); i++) {
                            var fileSummary = msg.getSnapshot(i);
                            System.out.println("  file=" + fileSummary.getFileName());
                            for (int j = 0; j < fileSummary.getViolationsCount(); j++) {
                                var violation = fileSummary.getViolations(j);
                                System.out.println("    column=" + violation.getColumn()
                                        + " number=" + violation.getNumber());
                            }
                        }
                    } catch (Exception e) {
                        System.err.println("[master] failed to parse partition summary: " + e.getMessage());
                    }
                }
                consumer.commitSync();
            }
        }
    }
}
