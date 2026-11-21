package com.linkmonitor.kafka.consumer;

import com.linkmonitor.kafka.consumer.handler.common.HandlerFactory;
import com.linkmonitor.kafka.consumer.handler.common.PartitionStateLoader;
import com.linkmonitor.kafka.consumer.handler.common.TopicHandler;
import com.linkmonitor.kafka.consumer.store.AttrPair;
import com.linkmonitor.kafka.consumer.store.FdPair;
import com.linkmonitor.kafka.consumer.store.StateStore;
import com.linkmonitor.kafka.consumer.store.UnreportedChanges;
import com.linkmonitor.kafka.consumer.store.WriteContext;
import org.apache.kafka.clients.consumer.ConsumerConfig;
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
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Properties;
import java.util.Set;

/**
 * One worker: owns a KafkaConsumer reading a fixed set of partitions, and those partitions'
 * state stores and violation maps. Run on a dedicated thread.
 *
 * Stop by calling {@link #requestStop()} from any thread — the worker exits cleanly
 * on its next poll cycle and closes its RocksDB stores.
 */
public final class ConsumerWorker implements Runnable {

    private static final int EMPTY_POLLS_ALERT_LIMIT = 5;

    private final int workerId;
    private final List<TopicPartition> partitions;
    private final String stateDir;
    private final KafkaConsumer<String, byte[]> consumer;

    private final Map<TopicPartition, StateStore> stores = new HashMap<>();
    private final Map<TopicPartition, Map<Long, Integer>> violationsMaps = new HashMap<>();
    private final Map<TopicPartition, Map<Long, Integer>> distinctMaps = new HashMap<>();
    private final Map<TopicPartition, Map<AttrPair, Integer>> intersectionMaps = new HashMap<>();
    private final Map<TopicPartition, Map<FdPair, Integer>> fdViolationMaps = new HashMap<>();
    private final PartitionSummaryClient summaryClient;
    // Per partition: the counters changed since its last report to the master, and when it was
    // last reported.
    private final Map<TopicPartition, UnreportedChanges> unreportedChanges = new HashMap<>();
    private final Map<TopicPartition, Long> lastReportNanos = new HashMap<>();
    private final long reportIntervalNanos;
    private final HandlerFactory handlers;
    private final int rocksdbBackgroundJobs;
    private final int rocksdbStatsIntervalSeconds;   // 0 = no RocksDB statistics

    // Read by Consumer's monitor: polls in a row that brought nothing while none of this worker's
    // partitions had lag, and when this worker first received records and last finished
    // processing them, in epoch millis (0 until it has). Only this worker's thread writes them.
    private volatile int caughtUpPolls;
    private volatile long firstRecordMillis;
    private volatile long lastRecordMillis;

    public ConsumerWorker(int workerId, String bootstrapServers, String groupId,
                          String stateDir, List<TopicPartition> partitions,
                          String masterHost, int masterPort, HandlerFactory handlers,
                          int maxPollRecords, int reportIntervalMs, int rocksdbBackgroundJobs,
                          int rocksdbStatsIntervalSeconds) {
        this.workerId = workerId;
        this.handlers = handlers;
        this.reportIntervalNanos = Duration.ofMillis(reportIntervalMs).toNanos();
        this.rocksdbBackgroundJobs = rocksdbBackgroundJobs;
        this.rocksdbStatsIntervalSeconds = rocksdbStatsIntervalSeconds;
        this.stateDir = stateDir;
        this.partitions = partitions;

        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.CLIENT_ID_CONFIG, "link-monitor-" + workerId);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        // The producer creates the topics with the partition count the pipeline expects.
        // Reading must never create them, or they get the broker's default of 1.
        props.put(ConsumerConfig.ALLOW_AUTO_CREATE_TOPICS_CONFIG, "false");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, maxPollRecords);
        this.consumer = new KafkaConsumer<>(props);
        // TODO: better to move everything to docker and have its own internal network handle everything
        this.summaryClient = new PartitionSummaryClient(masterHost, masterPort);

    }

    /** Wake the consumer out of poll. Safe to call from any thread. */
    public void requestStop() {
        consumer.wakeup();
    }

    /** Polls in a row that brought nothing while none of this worker's partitions had lag. */
    public int caughtUpPolls() {
        return caughtUpPolls;
    }

    /** When this worker first received records, in epoch millis; 0 until it has. */
    public long firstRecordMillis() {
        return firstRecordMillis;
    }

    /** When this worker last finished processing records, in epoch millis; 0 until it has. */
    public long lastRecordMillis() {
        return lastRecordMillis;
    }

    @Override
    public void run() {
        ConsumerMetricsReporter metricsReporter =
                new ConsumerMetricsReporter(consumer, Duration.ofSeconds(5), "worker-" + workerId);
        RocksDbStatsReporter rocksdbStats = rocksdbStatsIntervalSeconds > 0
                ? new RocksDbStatsReporter(Duration.ofSeconds(rocksdbStatsIntervalSeconds))
                : null;

        try {
            // Assigned rather than subscribed: Kafka never moves these partitions to another
            // worker, as their state lives only in this machine's stores.
            consumer.assign(partitions);
            for (TopicPartition tp : partitions) {
                open(tp);
            }

            System.out.printf("[worker-%d] Reading %s%n", workerId, partitions);

            while (true) {
                ConsumerRecords<String, byte[]> records;
                try {
                    records = consumer.poll(Duration.ofMillis(500));
                } catch (WakeupException e) {
                    break;
                }
                if (!records.isEmpty() && firstRecordMillis == 0) {
                    firstRecordMillis = System.currentTimeMillis();
                }

                Map<TopicPartition, OffsetAndMetadata> commitMap = new HashMap<>();

                for (TopicPartition tp : records.partitions()) {
                    List<ConsumerRecord<String, byte[]>> partRecords = records.records(tp);
                    StateStore store = stores.get(tp);

                    if (store == null) {
                        System.err.printf("[worker-%d] No state store for %s — skipping%n", workerId, tp);
                        continue;
                    }

                    try (WriteContext ctx = new WriteContext(store,
                            violationsMaps.get(tp),
                            distinctMaps.get(tp), intersectionMaps.get(tp),
                            fdViolationMaps.get(tp), unreportedChanges.get(tp))) {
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
                    // The batch and its offset are already in RocksDB, which is where a restart
                    // resumes from. Kafka's committed offset is only what lag is measured
                    // against, so the commit is sent without waiting for the broker; its reply is
                    // handled during a later poll, and close() waits for any still pending.
                    consumer.commitAsync(commitMap, (offsets, e) -> {
                        if (e != null) {
                            System.err.printf("[worker-%d] Kafka commit failed: %s%n", workerId, e.getMessage());
                        }
                    });
                }
                reportDue(commitMap.keySet());
                if (records.isEmpty()) {
                    caughtUpPolls = noLag() ? caughtUpPolls + 1 : 0;
                } else {
                    lastRecordMillis = System.currentTimeMillis();
                    caughtUpPolls = 0;
                }

                metricsReporter.maybeLog();
                if (rocksdbStats != null) {
                    rocksdbStats.maybeLog(stores);
                }
            }

        } finally {
            // Send whatever the master hasn't seen yet while the stores and client are still open.
            unreportedChanges.keySet().forEach(this::reportQuietly);
            stores.values().forEach(StateStore::close);
            summaryClient.closeQuietly();
            consumer.close();
        }
    }

    /**
     * Whether every partition of this worker is known to have nothing left to read. The lag comes
     * from the log end offset of the last fetch, so it costs no request, and is unknown until a
     * partition's first fetch returns.
     */
    private boolean noLag() {
        for (TopicPartition tp : partitions) {
            OptionalLong lag = consumer.currentLag(tp);
            if (lag.isEmpty() || lag.getAsLong() > 0) {
                return false;
            }
        }
        return true;
    }

    /**
     * Opens {@code tp}'s state store and loads its counts, resumes reading after the last offset
     * the store applied (or from the partition's start if it has none), and reports every entry:
     * the master may be new, or may hold what this worker reported before it restarted, and later
     * reports only carry what changes.
     */
    private void open(TopicPartition tp) {
        String path = stateDir + "/" + tp.topic() + "-" + tp.partition();
        try {
            StateStore store = new StateStore(path, rocksdbStatsIntervalSeconds > 0, rocksdbBackgroundJobs);
            stores.put(tp, store);
            violationsMaps.put(tp, PartitionStateLoader.loadViolations(store));
            // local IND contribution: distinct counts and shared-value counts
            distinctMaps.put(tp, PartitionStateLoader.loadDistinct(store));
            intersectionMaps.put(tp, PartitionStateLoader.loadIntersections(store));
            fdViolationMaps.put(tp, PartitionStateLoader.loadFdViolations(store));
            unreportedChanges.put(tp, new UnreportedChanges());
            long storedOffset = store.readOffset();
            if (storedOffset != StateStore.NO_OFFSET) {
                consumer.seek(tp, storedOffset + 1);
            } else {
                // A store with no offset holds no counts, so the partition is read from its start,
                // never from a committed offset an earlier run left in Kafka.
                consumer.seekToBeginning(List.of(tp));
            }
            reportSummary(tp, true);
        } catch (RocksDBException e) {
            throw new RuntimeException("Failed to open state store at " + path, e);
        }
    }

    /**
     * Reports the partitions with changes the master hasn't seen: once the report interval has
     * passed since a partition's last report, or as soon as a poll brings it nothing new, so a
     * partition that has caught up sends its final state at once. A report holds the current
     * value of each entry changed since the partition's last report, and the master keeps every
     * partition's last value per entry, so neither the entries left out nor the reports skipped
     * in between lose anything; reports stay blocking, so they reach the master in order.
     *
     * @param polled the partitions this poll brought records for
     */
    private void reportDue(Set<TopicPartition> polled) {
        long now = System.nanoTime();
        for (TopicPartition tp : unreportedChanges.keySet()) {
            Long last = lastReportNanos.get(tp);
            if (!polled.contains(tp) || last == null || now - last >= reportIntervalNanos) {
                reportQuietly(tp);
            }
        }
    }

    /** Reports what changed in {@code tp} since its last report, if anything did. */
    private void reportQuietly(TopicPartition tp) {
        UnreportedChanges changes = unreportedChanges.get(tp);
        if (!stores.containsKey(tp) || changes == null || changes.isEmpty()) return;
        try {
            reportSummary(tp, false);
        } catch (Exception e) {
            System.err.println(e.getMessage());
        }
    }

    /** Reports every entry of {@code tp} ({@code full}), or only those changed since its last report. */
    private void reportSummary(TopicPartition tp, boolean full) {
        UnreportedChanges changes = unreportedChanges.get(tp);
        var summary = full
                ? PartitionStateLoader.buildPartitionSummary(
                        tp,
                        violationsMaps.get(tp),
                        distinctMaps.get(tp),
                        intersectionMaps.get(tp),
                        fdViolationMaps.get(tp))
                : PartitionStateLoader.buildIncrementalPartitionSummary(
                        tp,
                        violationsMaps.get(tp),
                        distinctMaps.get(tp),
                        intersectionMaps.get(tp),
                        fdViolationMaps.get(tp),
                        changes);
        summaryClient.report(summary);
        changes.clear();
        lastReportNanos.put(tp, System.nanoTime());
    }
}
