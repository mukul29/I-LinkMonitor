package com.linkmonitor.kafka.consumer;

import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.Metric;
import org.apache.kafka.common.MetricName;

import java.time.Duration;
import java.util.Map;

/**
 * Periodic dump of Kafka's built-in consumer throughput metrics.
 * Call {@link #maybeLog()} after each poll; it self-rate-limits to the configured interval.
 *
 * To disable: stop constructing it / stop calling {@link #maybeLog()} — no other touch points.
 */
public final class ConsumerMetricsReporter {

    private static final String FETCH_GROUP = "consumer-fetch-manager-metrics";

    private final KafkaConsumer<?, ?> consumer;
    private final long intervalNanos;
    private final String label;
    private long lastLogNanos;

    public ConsumerMetricsReporter(KafkaConsumer<?, ?> consumer, Duration interval, String label) {
        this.consumer = consumer;
        this.intervalNanos = interval.toNanos();
        this.label = label;
        this.lastLogNanos = System.nanoTime();
    }

    /** No-op until the configured interval has elapsed since the last log. */
    public void maybeLog() {
        long now = System.nanoTime();
        if (now - lastLogNanos < intervalNanos) return;
        lastLogNanos = now;
        log();
    }

    private void log() {
        Map<MetricName, ? extends Metric> metrics = consumer.metrics();
        double recRate   = aggregate(metrics, "records-consumed-rate");
        double recTotal  = aggregate(metrics, "records-consumed-total");
        double byteRate  = aggregate(metrics, "bytes-consumed-rate");
        double fetchLatencyAvg = aggregate(metrics, "fetch-latency-avg");
        System.out.printf("[metrics:%s] %.0f rec/s | %.0f total | %.2f MB/s | fetch-latency-avg=%.1fms%n",
                label, recRate, recTotal, byteRate / 1_000_000.0, fetchLatencyAvg);
    }

    /**
     * Reads the aggregate (no-topic-tag) variant of the named fetch-manager metric.
     * Returns 0.0 if absent or non-numeric.
     */
    private static double aggregate(Map<MetricName, ? extends Metric> metrics, String name) {
        for (Map.Entry<MetricName, ? extends Metric> entry : metrics.entrySet()) {
            MetricName mn = entry.getKey();
            if (FETCH_GROUP.equals(mn.group())
                    && name.equals(mn.name())
                    && !mn.tags().containsKey("topic")) {
                Object v = entry.getValue().metricValue();
                return v instanceof Number ? ((Number) v).doubleValue() : 0.0;
            }
        }
        return 0.0;
    }
}
