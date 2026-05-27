package com.linkmonitor.kafka.consumer.handler;

import org.apache.kafka.clients.consumer.ConsumerRecord;

public class IndsHandler implements TopicHandler {

    @Override
    public void handle(ConsumerRecord<String, String> record) {

        System.out.printf(
                "[INDS HANDLER] [%s p=%d off=%d] key=%s%n%s%n%n",
                record.topic(),
                record.partition(),
                record.offset(),
                record.key(),
                record.value()
        );
    }
}