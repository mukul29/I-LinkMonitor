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
import org.rocksdb.WriteBatch;
import org.rocksdb.WriteOptions;

import java.io.Closeable;
import java.nio.charset.StandardCharsets;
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

    public StateStore(String path) throws RocksDBException {
        this.blockCache = new LRUCache(256L * 1024 * 1024);      // 256 MB hot-block cache
        this.bloomFilter = new BloomFilter(10, false);            // 10 bits/key, full-filter mode

        BlockBasedTableConfig tableConfig = new BlockBasedTableConfig()
                .setBlockCache(blockCache)
                .setFilterPolicy(bloomFilter)
                .setCacheIndexAndFilterBlocks(true);

        try (Options options = new Options()) {
            options.setCreateIfMissing(true);
            options.setTableFormatConfig(tableConfig);
            this.db = RocksDB.open(options, path);
        }
        // No setSync — WAL goes to OS page cache and is fsync'd lazily. Process crash
        // is recoverable; a host/OS crash can leave Kafka offsets ahead of durable state.
        this.writeOptions = new WriteOptions();
    }

    public byte[] get(byte[] key) throws RocksDBException {
        return db.get(key);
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
    }
}
