package com.linkmonitor.kafka.producer.generator;

import java.util.Map;

public final class GeneratorFactory {

    private static final Map<String, TopicGenerator> GENERATORS = Map.of(
            "debezium.inds", new IndGenerator(),
            "debezium.uccs", new UccGenerator(),
            "debezium.fds", new FdGenerator()
    );

    private GeneratorFactory() {
    }

    public static TopicGenerator getGenerator(String topic) {
        return GENERATORS.get(topic);
    }
}