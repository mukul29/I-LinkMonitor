package com.linkmonitor.kafka.consumer.handler;

import java.util.HashMap;
import java.util.Map;
import com.linkmonitor.kafka.consumer.AttributeRegistry;

public final class HandlerFactory {

    private static Map<String, TopicHandler<?>> HANDLERS = new HashMap<>();

    private HandlerFactory() {
    }

    public static void init(AttributeRegistry registry) {
        Map<String, TopicHandler<?>> m = new HashMap<>();
        m.put("debezium.ucc_ind", new CompositeTopicHandler(new UccHandler(), new IndHandler(registry)));
        m.put("debezium.fds", new FdsHandler());
        HANDLERS = m;
    }

    public static TopicHandler<?> getHandler(String topic) {
        return HANDLERS.get(topic);
    }
}