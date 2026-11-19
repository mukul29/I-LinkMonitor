package com.linkmonitor.kafka.consumer.store;

import org.rocksdb.BlockBasedTableConfig;
import org.rocksdb.BloomFilter;
import org.rocksdb.Cache;
import org.rocksdb.Filter;
import org.rocksdb.LRUCache;
import org.rocksdb.Options;
import org.rocksdb.ReadOptions;
import org.rocksdb.RocksDB;
import org.rocksdb.RocksDBException;
import org.rocksdb.RocksIterator;
import org.rocksdb.Slice;
import org.rocksdb.Statistics;
import org.rocksdb.StatsLevel;
import org.rocksdb.WriteBatch;
import org.rocksdb.WriteOptions;

import java.io.Closeable;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.function.BiConsumer;
import java.util.function.Consumer;

/**
 * Owns one RocksDB instance holding the durable UCC state for a single Kafka partition,
 * plus the last offset folded into it. Exposes point reads, prefix scans, and atomic batch
 * writes; not thread-safe by contract, since one worker thread owns each partition.
 */
public final class StateStore implements Closeable {

    static final byte[] OFFSET_KEY = "__offset__".getBytes(StandardCharsets.UTF_8);
    public static final long NO_OFFSET = -1L;

    static {
        RocksDB.loadLibrary();
    }

    private final RocksDB db;
    private final WriteOptions writeOptions;
    // Held as fields because the C++ side keeps a reference; they must outlive the DB.
    private final Cache blockCache;
    private final Filter bloomFilter;
    private final Statistics statistics;   // null unless requested

    /** A store without statistics, with RocksDB's default of 2 background jobs. */
    public StateStore(String path) throws RocksDBException {
        this(path, false, 2);
    }

    /**
     * @param collectStats   attach RocksDB statistics, read through {@link #statistics()}; costs a
     *                       few percent of throughput
     * @param backgroundJobs RocksDB's max_background_jobs: flushes and compactions this store may
     *                       run at once. A quarter of them (at least 1) are flushes, the rest
     *                       compactions. The threads that run them are shared by every store in
     *                       the process, and RocksDB grows those pools to the largest such split
     *                       any store asks for, so the same value everywhere sets the pool sizes.
     */
    public StateStore(String path, boolean collectStats, int backgroundJobs) throws RocksDBException {
        // 256 MB for data blocks only; indexes and filters live outside it (below).
        this.blockCache = new LRUCache(256L * 1024 * 1024);
        this.bloomFilter = new BloomFilter(10, false);            // 10 bits/key, full-filter mode
        this.statistics = collectStats ? new Statistics() : null;

        // Each file's index and filter are read into memory when RocksDB opens the file and kept
        // there until the file is deleted; every file stays open (max_open_files is unlimited by
        // default). A lookup searches them directly: no cache lookup, nothing to evict, and one
        // search per file. The cost is memory that grows with the keys stored, about 1.25 bytes
        // per key for the filter plus one index entry per data block.
        BlockBasedTableConfig tableConfig = new BlockBasedTableConfig()
                .setBlockCache(blockCache)
                .setFilterPolicy(bloomFilter)
                .setCacheIndexAndFilterBlocks(false);

        try (Options options = new Options()) {
            options.setCreateIfMissing(true);
            options.setTableFormatConfig(tableConfig);
            options.setMaxBackgroundJobs(backgroundJobs);
            // A bloom filter over each memtable's whole keys, sized at 10% of the write buffer.
            // Most lookups are for keys that don't exist yet, so this lets them skip the
            // memtable's skip-list search; the files' own filters cover the rest of a lookup.
            options.setMemtableWholeKeyFiltering(true);
            options.setMemtablePrefixBloomSizeRatio(0.1);
            if (statistics != null) {
                statistics.setStatsLevel(StatsLevel.EXCEPT_DETAILED_TIMERS);
                options.setStatistics(statistics);
            }
            this.db = RocksDB.open(options, path);
        }
        // No setSync — WAL goes to OS page cache and is fsync'd lazily. Process crash
        // is recoverable; a host/OS crash can leave Kafka offsets ahead of durable state.
        this.writeOptions = new WriteOptions();
    }

    public byte[] get(byte[] key) throws RocksDBException {
        return db.get(key);
    }

    /**
     * Looks up many keys in one call; the result holds each key's value, or null, in the same
     * order. RocksDB sorts the keys and works through memtables and files for the whole list at
     * once, so it does far less work per key than one {@link #get} each.
     */
    public List<byte[]> multiGet(List<byte[]> keys) throws RocksDBException {
        return db.multiGetAsList(keys);
    }

    /** RocksDB statistics for this store, or null when they weren't requested. */
    public Statistics statistics() {
        return statistics;
    }

    /**
     * A numeric RocksDB property, such as {@code rocksdb.num-files-at-level0}. Read as text
     * because some numeric properties, that one included, aren't available as integers.
     */
    public long property(String name) throws RocksDBException {
        return Long.parseLong(db.getProperty(name).trim());
    }

    public void write(WriteBatch batch) throws RocksDBException {
        db.write(writeOptions, batch);
    }

    /** Iterates all keys in [{@code fromKey}, {@code toKeyExclusive}), calling visitor for each. */
    public void scan(byte[] fromKey, byte[] toKeyExclusive, BiConsumer<byte[], byte[]> visitor)
            throws RocksDBException {
        try (Slice upperBound = new Slice(toKeyExclusive);
             ReadOptions opts = new ReadOptions()) {
            opts.setIterateUpperBound(upperBound);
            try (RocksIterator it = db.newIterator(opts)) {
                for (it.seek(fromKey); it.isValid(); it.next()) {
                    visitor.accept(it.key(), it.value());
                }
            }
        }
    }

    public void scanKeys(byte[] fromKey, byte[] toKeyExclusive, Consumer<byte[]> visitor)
        throws RocksDBException {
        try (Slice upperBound = new Slice(toKeyExclusive);
            ReadOptions opts = new ReadOptions()) {
                opts.setIterateUpperBound(upperBound);
                opts.setFillCache(false);

                try (RocksIterator it = db.newIterator(opts)) {
                    for (it.seek(fromKey); it.isValid(); it.next()) {
                        visitor.accept(it.key());   // never touches value()
                    }
                    it.status();   // throws RocksDBException if the scan ended due to an error
                }
        }
    }

    /** Returns the last durably committed Kafka offset, or {@code NO_OFFSET} if none. */
    public long readOffset() throws RocksDBException {
        byte[] raw = db.get(OFFSET_KEY);
        return raw == null ? NO_OFFSET : Long.parseLong(new String(raw, StandardCharsets.UTF_8));
    }

    static byte[] offsetKey() {
        return OFFSET_KEY;
    }

    @Override
    public void close() {
        writeOptions.close();
        db.close();
        bloomFilter.close();
        blockCache.close();
        if (statistics != null) {
            statistics.close();
        }
    }
}
