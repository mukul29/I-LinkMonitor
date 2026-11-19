package com.linkmonitor.kafka.consumer.handler.common;

import com.linkmonitor.kafka.consumer.LinkEventProto.InvertedIndexDelta;
import com.linkmonitor.kafka.consumer.MasterCatalogProto.DependencyKind;
import com.linkmonitor.kafka.consumer.handler.fds.FdsHandler;
import com.linkmonitor.kafka.consumer.handler.ind.IndHandler;
import com.linkmonitor.kafka.consumer.handler.ucc.UccHandler;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * The handler for each topic, built for the dependency types a run profiles. One instance is
 * shared by every worker thread, so handlers must keep their state in the WriteContext.
 */
public final class HandlerFactory {

    private final Map<String, TopicHandler<?>> handlers;

    @SuppressWarnings({"unchecked", "rawtypes"})
    public HandlerFactory(Set<DependencyKind> profiled) {
        Map<String, TopicHandler<?>> byTopic = new HashMap<>();

        // UCC and IND read the same messages and share the frequency pass in
        // CompositeTopicHandler; each only adds its own handler on top.
        List<TopicHandler<InvertedIndexDelta>> uccInd = new ArrayList<>();
        if (profiled.contains(DependencyKind.UCC)) uccInd.add(new UccHandler());
        if (profiled.contains(DependencyKind.IND)) uccInd.add(new IndHandler());
        if (!uccInd.isEmpty()) {
            byTopic.put("debezium.ucc_ind", new CompositeTopicHandler(uccInd.toArray(new TopicHandler[0])));
        }

        if (profiled.contains(DependencyKind.FD)) {
            byTopic.put("debezium.fds", new FdsHandler());
        }

        this.handlers = Map.copyOf(byTopic);
    }

    /** The handler for {@code topic}, or null when no profiled dependency type needs it. */
    public TopicHandler<?> getHandler(String topic) {
        return handlers.get(topic);
    }

    /** The topics that have a handler, which are the only ones the workers subscribe to. */
    public Set<String> topics() {
        return handlers.keySet();
    }
}
