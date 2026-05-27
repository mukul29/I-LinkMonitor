package com.linkmonitor.kafka.consumer.handler;

import org.apache.kafka.clients.consumer.ConsumerRecord;

public interface TopicHandler {

    void handle(ConsumerRecord<String, String> record);
}