package com.linkmonitor.kafka.consumer.handler.common;

import com.linkmonitor.kafka.consumer.store.BytesKey;
import com.linkmonitor.kafka.consumer.store.WriteContext;

import it.unimi.dsi.fastutil.ints.Int2ObjectOpenHashMap;
import org.rocksdb.RocksDBException;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * The batch's view of the value counts UCC and IND share: how many rows of an attribute hold a
 * value, one count key per (file, column, value).
 *
 * {@link #prefetch} loads every count a poll will touch with one RocksDB multiGet; updates then
 * read and write this map, and also stage each write into the batch for flush(). A key that
 * wasn't prefetched is read from RocksDB on first use; anything this batch has already written
 * is in the map, so that read is never stale. The map lives exactly as long as the batch.
 *
 * Each entry keeps the count before and after its latest update, and the entries the current
 * message updated are also indexed by column, so the UCC and IND handlers read that message's
 * transitions without building or hashing its count keys again.
 */
public final class FrequencyWriteContext {

    private final WriteContext ctx;
    // Every count this batch has read or written, by count key; 0 for keys that don't exist.
    private Map<BytesKey, FrequencyTransition> counts = new HashMap<>();
    // The transitions of the message being handled, by column id; reset by startMessage().
    private final Int2ObjectOpenHashMap<FrequencyTransition> message = new Int2ObjectOpenHashMap<>();

    public FrequencyWriteContext(WriteContext ctx) {
        this.ctx = ctx;
    }

    /** Loads the counts of {@code keys} with one RocksDB call, skipping keys already known. */
    public void prefetch(List<byte[]> keys) throws RocksDBException {
        if (counts.isEmpty()) {
            // Sized for every key up front, so the map never has to grow and rehash.
            counts = HashMap.newHashMap(keys.size());
        }

        Map<BytesKey, byte[]> toLoad = LinkedHashMap.newLinkedHashMap(keys.size());
        for (byte[] key : keys) {
            BytesKey wrapped = new BytesKey(key);
            if (!counts.containsKey(wrapped)) {
                toLoad.putIfAbsent(wrapped, key);
            }
        }
        if (toLoad.isEmpty()) return;

        List<BytesKey> loadKeys = new ArrayList<>(toLoad.keySet());
        List<byte[]> values = ctx.multiGet(new ArrayList<>(toLoad.values()));
        for (int i = 0; i < loadKeys.size(); i++) {
            counts.put(loadKeys.get(i), new FrequencyTransition(StateKeys.decodeInt(values.get(i))));
        }
    }

    /** Starts the next message: transitions recorded from here on are that message's. */
    public void startMessage() {
        message.clear();
    }

    /**
     * Applies {@code delta} to how many rows of (fileId, columnId) hold {@code value}, floored at
     * 0, stages the new count, and records the transition as the current message's for
     * {@code columnId}.
     */
    public void apply(int fileId, int columnId, String value, int delta) throws RocksDBException {
        BytesKey key = new BytesKey(StateKeys.countKey(fileId, columnId, value));
        FrequencyTransition count = counts.get(key);
        if (count == null) {
            count = new FrequencyTransition(StateKeys.decodeInt(ctx.get(key.bytes())));
            counts.put(key, count);
        }
        count.apply(delta);
        ctx.put(key.bytes(), StateKeys.encodeInt(count.newCount()));
        message.put(columnId, count);
    }

    /** The current message's transition for {@code columnId}, or null if it didn't touch that column. */
    public FrequencyTransition transition(int columnId) {
        return message.get(columnId);
    }
}
