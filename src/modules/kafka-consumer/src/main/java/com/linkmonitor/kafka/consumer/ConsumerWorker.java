package com.linkmonitor.kafka.consumer;

import com.linkmonitor.kafka.consumer.handler.common.HandlerFactory;
import com.linkmonitor.kafka.consumer.handler.common.PartitionStateLoader;
import com.linkmonitor.kafka.consumer.handler.common.TopicHandler;
import com.linkmonitor.kafka.consumer.store.AttrPair;
import com.linkmonitor.kafka.consumer.store.FdPair;
import com.linkmonitor.kafka.consumer.store.ReadCache;
import com.linkmonitor.kafka.consumer.store.StateStore;
import com.linkmonitor.kafka.consumer.store.WriteContext;
import org.apache.kafka.clients.consumer.CommitFailedException;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.rocksdb.RocksDBException;

import java.time.Duration;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;

/**
 * One consumer instance in the group: owns a KafkaConsumer, its assigned partitions'
 * state stores, violation maps, and read caches. Run on a dedicated thread.
 *
 * Stop by calling {@link #requestStop()} from any thread — the worker exits cleanly
 * on its next poll cycle and closes its RocksDB stores.
 */
public final class ConsumerWorker implements Runnable {

    private static final int READ_CACHE_MAX_ENTRIES = 1_000_000;
    private static final int EMPTY_POLLS_ALERT_LIMIT = 5;

    private final int workerId;
    private final List<String> topics;
    private final String stateDir;
    private final KafkaConsumer<String, byte[]> consumer;

    private final Map<TopicPartition, StateStore> stores = new HashMap<>();
    private final Map<TopicPartition, Map<Long, Integer>> violationsMaps = new HashMap<>();
    private final Map<TopicPartition, Map<Long, Integer>> distinctMaps = new HashMap<>();
    private final Map<TopicPartition, Map<AttrPair, Integer>> intersectionMaps = new HashMap<>();
    private final Map<TopicPartition, Map<FdPair, Integer>> fdViolationMaps = new HashMap<>();
    private final Map<TopicPartition, ReadCache> readCaches = new HashMap<>();
    private final PartitionSummaryClient summaryClient;
    private final HandlerFactory handlers;
    private final int rocksdbBackgroundJobs;
    private final int rocksdbStatsIntervalSeconds;   // 0 = no RocksDB statistics

    public ConsumerWorker(int workerId, String bootstrapServers, String groupId,
                          String stateDir, List<String> topics,
                          String masterHost, int masterPort, HandlerFactory handlers,
                          int rocksdbBackgroundJobs, int rocksdbStatsIntervalSeconds) {
        this.workerId = workerId;
        this.handlers = handlers;
        this.rocksdbBackgroundJobs = rocksdbBackgroundJobs;
        this.rocksdbStatsIntervalSeconds = rocksdbStatsIntervalSeconds;
        this.stateDir = stateDir;
        this.topics = topics;

        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.CLIENT_ID_CONFIG, "link-monitor-" + workerId);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        // The producer creates the topics with the partition count the pipeline expects.
        // Subscribing must never create them, or they get the broker's default of 1.
        props.put(ConsumerConfig.ALLOW_AUTO_CREATE_TOPICS_CONFIG, "false");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        props.put(ConsumerConfig.PARTITION_ASSIGNMENT_STRATEGY_CONFIG,
                "org.apache.kafka.clients.consumer.RangeAssignor");
        this.consumer = new KafkaConsumer<>(props);
        // TODO: better to move everything to docker and have its own internal network handle everything
        this.summaryClient = new PartitionSummaryClient(masterHost, masterPort);

    }

    /** Wake the consumer out of poll. Safe to call from any thread. */
    public void requestStop() {
        consumer.wakeup();
    }

    @Override
    public void run() {
        ConsumerMetricsReporter metricsReporter =
                new ConsumerMetricsReporter(consumer, Duration.ofSeconds(5), "worker-" + workerId);
        RocksDbStatsReporter rocksdbStats = rocksdbStatsIntervalSeconds > 0
                ? new RocksDbStatsReporter(Duration.ofSeconds(rocksdbStatsIntervalSeconds))
                : null;

        try {
            consumer.subscribe(topics, new ConsumerRebalanceListener() {
                @Override
                public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
                    for (TopicPartition tp : partitions) {
                        String path = stateDir + "/" + tp.topic() + "-" + tp.partition();
                        try {
                            StateStore store = new StateStore(path, rocksdbStatsIntervalSeconds > 0,
                                    rocksdbBackgroundJobs);
                            stores.put(tp, store);
                            violationsMaps.put(tp, PartitionStateLoader.loadViolations(store));
                            // local IND contribution: distinct counts and shared-value counts
                            distinctMaps.put(tp, PartitionStateLoader.loadDistinct(store));
                            intersectionMaps.put(tp, PartitionStateLoader.loadIntersections(store));
                            fdViolationMaps.put(tp, PartitionStateLoader.loadFdViolations(store));
                            readCaches.put(tp, new ReadCache(READ_CACHE_MAX_ENTRIES));
                            long storedOffset = store.readOffset();
                            if (storedOffset != StateStore.NO_OFFSET) {
                                consumer.seek(tp, storedOffset + 1);
                            }
                            reportSummary(tp);
                        } catch (RocksDBException e) {
                            throw new RuntimeException("Failed to open state store at " + path, e);
                        }
                    }
                }

                @Override
                public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
                    for (TopicPartition tp : partitions) {
                        StateStore store = stores.remove(tp);
                        violationsMaps.remove(tp);
                        distinctMaps.remove(tp);
                        intersectionMaps.remove(tp);
                        fdViolationMaps.remove(tp);
                        readCaches.remove(tp);
                        if (store != null) {
                            store.close();
                        }
                    }
                }
            });

            System.out.printf("[worker-%d] Subscribed to %s%n", workerId, topics);

            while (true) {
                ConsumerRecords<String, byte[]> records;
                try {
                    records = consumer.poll(Duration.ofMillis(500));
                } catch (WakeupException e) {
                    break;
                }

                Map<TopicPartition, OffsetAndMetadata> commitMap = new HashMap<>();

                for (TopicPartition tp : records.partitions()) {
                    List<ConsumerRecord<String, byte[]>> partRecords = records.records(tp);
                    StateStore store = stores.get(tp);

                    if (store == null) {
                        System.err.printf("[worker-%d] No state store for %s — skipping%n", workerId, tp);
                        continue;
                    }

                    try (WriteContext ctx = new WriteContext(store, readCaches.get(tp),
                            violationsMaps.get(tp),
                            distinctMaps.get(tp), intersectionMaps.get(tp),
                            fdViolationMaps.get(tp))) {
                        // All of a partition's records share its topic, so one handler serves them.
                        TopicHandler<?> handler = handlers.getHandler(tp.topic());
                        if (handler != null) {
                            handler.prepareBatch(partRecords, ctx);
                        }
                        for (ConsumerRecord<String, byte[]> record : partRecords) {
                            if (handler != null) {
                                handler.dispatch(record, ctx);
                            }
                            ctx.setOffset(record.offset());
                        }
                        ctx.flush();
                    } catch (RocksDBException e) {
                        throw new RuntimeException("RocksDB write failed for " + tp, e);
                    }

                    long lastOffset = partRecords.get(partRecords.size() - 1).offset();
                    commitMap.put(tp, new OffsetAndMetadata(lastOffset + 1));
                }

                if (!commitMap.isEmpty()) {
                    try {
                        consumer.commitSync(commitMap);
                    } catch (CommitFailedException e) {
                        System.err.printf("[worker-%d] Kafka commit failed (rebalance): %s%n",
                                workerId, e.getMessage());
                    } catch (WakeupException e) {
                        // A stop request can land here instead of in poll(). The batch and its
                        // offset are already in RocksDB, which is where a restart resumes from.
                        break;
                    }

                    for (TopicPartition tp : commitMap.keySet()) {
                        StateStore store = stores.get(tp);
                        if (store != null) {
                            try {
                                reportSummary(tp);
                            } catch (Exception e) {
                                System.err.println(e.getMessage());
                            }
                        }
                    }
                }

                metricsReporter.maybeLog();
                if (rocksdbStats != null) {
                    rocksdbStats.maybeLog(stores);
                }
            }

        } finally {
            stores.values().forEach(StateStore::close);
            summaryClient.closeQuietly();
            consumer.close();
        }
    }

    private void reportSummary(TopicPartition tp) {
        var summary = PartitionStateLoader.buildPartitionSummary(
                tp, violationsMaps.get(tp), distinctMaps.get(tp),
                intersectionMaps.get(tp), fdViolationMaps.get(tp));
        summaryClient.report(summary);
    }
}
