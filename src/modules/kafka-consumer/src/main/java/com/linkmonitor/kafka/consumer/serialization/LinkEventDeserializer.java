package com.linkmonitor.kafka.consumer.serialization;

import com.google.protobuf.InvalidProtocolBufferException;
import com.linkmonitor.kafka.consumer.LinkEventProto;

public class LinkEventDeserializer extends ProtobufDeserializer<LinkEventProto.LinkEvent> {

    @Override
    protected LinkEventProto.LinkEvent parse(byte[] data) throws InvalidProtocolBufferException {
        return LinkEventProto.LinkEvent.parseFrom(data);
    }
}
