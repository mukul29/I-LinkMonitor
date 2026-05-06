package com.linkmonitor.kafka.consumer.serialization;

import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.MessageLite;
import org.apache.kafka.common.serialization.Deserializer;

public abstract class ProtobufDeserializer<T extends MessageLite> implements Deserializer<T> {

    protected abstract T parse(byte[] data) throws InvalidProtocolBufferException;

    @Override
    public T deserialize(String topic, byte[] data) {
        if (data == null) return null;
        try {
            return parse(data);
        } catch (InvalidProtocolBufferException e) {
            throw new RuntimeException("Failed to deserialize " + getClass().getSimpleName() + " from topic " + topic, e);
        }
    }
}
