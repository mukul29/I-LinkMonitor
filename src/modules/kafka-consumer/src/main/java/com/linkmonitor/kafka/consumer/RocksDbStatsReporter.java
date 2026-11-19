package com.linkmonitor.kafka.consumer;

import com.linkmonitor.kafka.consumer.store.StateStore;
import org.apache.kafka.common.TopicPartition;
import org.rocksdb.HistogramData;
import org.rocksdb.HistogramType;
import org.rocksdb.RocksDBException;
import org.rocksdb.Statistics;
import org.rocksdb.TickerType;

import java.time.Duration;
import java.util.Map;

/**
 * Periodic dump of RocksDB statistics for each state store a worker owns, one line per store
 * that did any reads or writes. Counters and latencies cover the interval since the previous
 * line, because statistics are reset after each read; file and memtable figures are the store's
 * state at that moment. Call {@link #maybeLog} after each poll; it rate-limits itself.
 */
final class RocksDbStatsReporter {

    private static final long MB = 1024 * 1024;

    private final long intervalNanos;
    private long lastLogNanos;

    RocksDbStatsReporter(Duration interval) {
        this.intervalNanos = interval.toNanos();
        this.lastLogNanos = System.nanoTime();
    }

    /** No-op until the configured interval has elapsed since the last dump. */
    void maybeLog(Map<TopicPartition, StateStore> stores) {
        long now = System.nanoTime();
        if (now - lastLogNanos < intervalNanos) return;
        lastLogNanos = now;
        stores.forEach(RocksDbStatsReporter::log);
    }

    private static void log(TopicPartition tp, StateStore store) {
        Statistics s = store.statistics();
        if (s == null) return;
        try {
            // Keys looked up one at a time (get) plus keys looked up in batches (multiGet).
            long lookups = s.getTickerCount(TickerType.NUMBER_KEYS_READ)
                    + s.getTickerCount(TickerType.NUMBER_MULTIGET_KEYS_READ);
            long writes = s.getTickerCount(TickerType.NUMBER_KEYS_WRITTEN);
            if (lookups == 0 && writes == 0) return;

            HistogramData get = s.getHistogramData(HistogramType.DB_GET);
            HistogramData multiGet = s.getHistogramData(HistogramType.DB_MULTIGET);
            HistogramData sstRead = s.getHistogramData(HistogramType.SST_READ_MICROS);
            StringBuilder line = new StringBuilder("[rocksdb:").append(tp).append(']');
            // Lookups and where they were answered
            field(line, "lookups", lookups);
            line.append(String.format(" get_p50_us=%.1f get_p99_us=%.1f", get.getMedian(), get.getPercentile99()));
            // A multiGet latency covers the whole call, not one key.
            field(line, "multigets", s.getTickerCount(TickerType.NUMBER_MULTIGET_CALLS));
            line.append(String.format(" multiget_p50_us=%.1f multiget_p99_us=%.1f",
                    multiGet.getMedian(), multiGet.getPercentile99()));
            field(line, "multiget_found", s.getTickerCount(TickerType.NUMBER_MULTIGET_KEYS_FOUND));
            field(line, "memtable_hit", s.getTickerCount(TickerType.MEMTABLE_HIT));
            field(line, "memtable_miss", s.getTickerCount(TickerType.MEMTABLE_MISS));
            field(line, "hit_l0", s.getTickerCount(TickerType.GET_HIT_L0));
            field(line, "hit_l1", s.getTickerCount(TickerType.GET_HIT_L1));
            field(line, "hit_l2plus", s.getTickerCount(TickerType.GET_HIT_L2_AND_UP));
            field(line, "bloom_useful", s.getTickerCount(TickerType.BLOOM_FILTER_USEFUL));
            field(line, "bloom_positive", s.getTickerCount(TickerType.BLOOM_FILTER_FULL_POSITIVE));
            field(line, "bloom_true_positive", s.getTickerCount(TickerType.BLOOM_FILTER_FULL_TRUE_POSITIVE));
            // Block cache, by block type
            field(line, "data_hit", s.getTickerCount(TickerType.BLOCK_CACHE_DATA_HIT));
            field(line, "data_miss", s.getTickerCount(TickerType.BLOCK_CACHE_DATA_MISS));
            field(line, "index_hit", s.getTickerCount(TickerType.BLOCK_CACHE_INDEX_HIT));
            field(line, "index_miss", s.getTickerCount(TickerType.BLOCK_CACHE_INDEX_MISS));
            field(line, "filter_hit", s.getTickerCount(TickerType.BLOCK_CACHE_FILTER_HIT));
            field(line, "filter_miss", s.getTickerCount(TickerType.BLOCK_CACHE_FILTER_MISS));
            // Disk
            field(line, "sst_reads", sstRead.getCount());
            line.append(String.format(" sst_read_p99_us=%.1f", sstRead.getPercentile99()));
            field(line, "writes", writes);
            field(line, "compact_read_mb", s.getTickerCount(TickerType.COMPACT_READ_BYTES) / MB);
            field(line, "compact_write_mb", s.getTickerCount(TickerType.COMPACT_WRITE_BYTES) / MB);
            field(line, "stall_ms", s.getTickerCount(TickerType.STALL_MICROS) / 1000);
            // Shape right now
            field(line, "l0_files", store.property("rocksdb.num-files-at-level0"));
            field(line, "sst_mb", store.property("rocksdb.total-sst-files-size") / MB);
            field(line, "keys", store.property("rocksdb.estimate-num-keys"));
            field(line, "memtable_mb", store.property("rocksdb.cur-size-all-mem-tables") / MB);
            field(line, "block_cache_mb", store.property("rocksdb.block-cache-usage") / MB);
            // Indexes and filters of every open file, held outside the block cache.
            field(line, "table_readers_mb", store.property("rocksdb.estimate-table-readers-mem") / MB);
            field(line, "compactions", store.property("rocksdb.num-running-compactions"));
            field(line, "flushes", store.property("rocksdb.num-running-flushes"));
            System.out.println(line);

            s.reset();
        } catch (RocksDBException e) {
            System.err.println("[rocksdb:" + tp + "] could not read statistics: " + e.getMessage());
        }
    }

    private static void field(StringBuilder line, String name, long value) {
        line.append(' ').append(name).append('=').append(value);
    }
}
