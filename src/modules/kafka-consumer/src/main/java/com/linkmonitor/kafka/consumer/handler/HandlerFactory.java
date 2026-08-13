package com.linkmonitor.kafka.consumer.handler;

import java.util.Map;

public final class HandlerFactory {

    private static final Map<String, TopicHandler<?>> HANDLERS = Map.of(
            "debezium.ucc_ind", new UccHandler(),
            "debezium.fds", new FdsHandler()
    );

    private HandlerFactory() {
    }

    public static TopicHandler<?> getHandler(String topic) {
        return HANDLERS.get(topic);
    }
}