package com.linkmonitor.kafka.producer.serialization;

import com.google.protobuf.MessageLite;
import org.apache.kafka.common.serialization.Serializer;

public abstract class ProtobufSerializer<T extends MessageLite> implements Serializer<T> {

    @Override
    public byte[] serialize(String topic, T message) {
        if (message == null) return null;
        return message.toByteArray();
    }
}
