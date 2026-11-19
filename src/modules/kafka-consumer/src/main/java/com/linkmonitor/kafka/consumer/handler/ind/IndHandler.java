package com.linkmonitor.kafka.consumer.handler.ind;

import com.google.protobuf.InvalidProtocolBufferException;
import com.linkmonitor.kafka.consumer.LinkEventProto.InvertedIndexDelta;
import com.linkmonitor.kafka.consumer.handler.common.FrequencyTransition;
import com.linkmonitor.kafka.consumer.handler.common.FrequencyWriteContext;
import com.linkmonitor.kafka.consumer.handler.common.StateKeys;
import com.linkmonitor.kafka.consumer.handler.common.TopicHandler;
import com.linkmonitor.kafka.consumer.store.WriteContext;

import it.unimi.dsi.fastutil.longs.LongIterator;
import it.unimi.dsi.fastutil.longs.LongOpenHashSet;
import it.unimi.dsi.fastutil.longs.LongSet;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.rocksdb.RocksDBException;

import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * IND handler implementing unary inclusion dependency bookkeeping per partition.
 *
 * A subseteq B holds when every value of A is also in B, which this tracks as two counts
 * the partition can observe directly: how many distinct values an attribute holds, and how
 * many values a pair of attributes shares. A subseteq B is then {@code distinct(A) ==
 * intersection(A, B)}, summed over partitions.
 *
 * Counting what is *shared* rather than what is *missing* is what makes this partition-safe.
 * An intersection only moves when two attributes are seen holding the same value, so both are
 * necessarily present here; nothing has to be known about attributes this partition has never
 * encountered, and no counter needs back-filling when one shows up late. It is also far less
 * work: a value touches only the attributes that actually hold it, not every attribute in the
 * partition.
 *
 * A record carries one value and one file, and its column deltas are collected into an
 * entering set and a leaving set applied together. Which attributes hold the value comes from
 * {@link IndWriteContext}, which loads every value of a poll in one lookup before the records
 * are handled; the producer keys by value, so every record for a value lands here.
 */
public class IndHandler extends TopicHandler<InvertedIndexDelta> {

    @Override
    protected InvertedIndexDelta parse(byte[] bytes) throws InvalidProtocolBufferException {
        return InvertedIndexDelta.parseFrom(bytes);
    }

    /**
     * Looks up which attributes hold each value of the poll, in one RocksDB call. Whether a
     * record makes its value enter or leave an attribute is only known once its counts move,
     * so every value is looked up.
     */
    @Override
    protected void prepareMessages(List<InvertedIndexDelta> messages, WriteContext ctx) throws RocksDBException {
        Set<String> values = new LinkedHashSet<>();
        for (InvertedIndexDelta msg : messages) {
            values.add(msg.getValue());
        }
        ctx.ind().prefetch(values);
    }

    @Override
    public void handle(ConsumerRecord<String, InvertedIndexDelta> record, WriteContext ctx) {
        InvertedIndexDelta msg = record.value();
        int fileId = msg.getFileId();
        String value = msg.getValue();

        LongSet enters = new LongOpenHashSet();
        LongSet leaves = new LongOpenHashSet();
        FrequencyWriteContext counts = ctx.frequencies();

        for (Map.Entry<Integer, Integer> entry : msg.getColumnDeltasMap().entrySet()) {
            long attr = StateKeys.packId(fileId, entry.getKey());
            // FrequencyProcessor already kept this message's transition per column.
            FrequencyTransition t = counts.transition(entry.getKey());
            if (t == null) continue; // defensive

            if (t.oldCount() <= 0 && t.newCount() > 0) {
                enters.add(attr);
            } else if (t.oldCount() > 0 && t.newCount() <= 0) {
                leaves.add(attr);
            }
            // 1<->2, 2<->1, 0->0: no membership change, nothing to do.
        }

        try {
            applyEnters(value, enters, ctx);
            applyLeaves(value, leaves, ctx);
        } catch (RocksDBException e) {
            throw new RuntimeException(
                    "Failed to update IND state for file=" + fileId + " value=" + value, e);
        }
    }

    /** Every attribute in {@code enters} gains {@code value} at once. */
    private void applyEnters(String value, LongSet enters, WriteContext ctx)
            throws RocksDBException {
        if (enters.isEmpty()) return;

        IndWriteContext ind = ctx.ind();
        LongSet present = othersHolding(value, enters, ind);

        applyShares(ind, enters, present, +1);

        for (LongIterator it = enters.iterator(); it.hasNext(); ) {
            long x = it.nextLong();
            ind.adjustDistinct(x, +1);
            ind.addMembership(value, x);
        }
    }

    /** Every attribute in {@code leaves} loses {@code value} at once. */
    private void applyLeaves(String value, LongSet leaves, WriteContext ctx)
            throws RocksDBException {
        if (leaves.isEmpty()) return;

        IndWriteContext ind = ctx.ind();
        LongSet present = othersHolding(value, leaves, ind);

        applyShares(ind, leaves, present, -1);

        for (LongIterator it = leaves.iterator(); it.hasNext(); ) {
            long x = it.nextLong();
            ind.adjustDistinct(x, -1);
            ind.removeMembership(value, x);
        }
    }

    /**
     * Moves every intersection the value's arrival or departure changes, by {@code delta}.
     *
     * Two groups of pairs shift, and only these two. Each changing attribute starts or stops
     * sharing the value with everything in {@code present}, and the changing attributes start
     * or stop sharing it with each other — they all gain or lose it in the same instant. Pairs
     * within {@code present} are untouched: both of them held the value before and still do.
     */
    private void applyShares(IndWriteContext ind, LongSet changing, LongSet present, int delta)
            throws RocksDBException {
        long[] changed = changing.toLongArray();

        for (long x : changed) {
            for (LongIterator it = present.iterator(); it.hasNext(); ) {
                ind.adjustIntersection(x, it.nextLong(), delta);
            }
        }

        for (int i = 0; i < changed.length; i++) {
            for (int j = i + 1; j < changed.length; j++) {
                ind.adjustIntersection(changed[i], changed[j], delta);
            }
        }
    }

    /**
     * Attributes holding {@code value} apart from those in {@code changing}.
     *
     * For an enter these are the attributes that already had it; for a leave, those that keep
     * it — membership is not removed until the end, so the same exclusion serves both. The
     * changing attributes are handled against each other separately, which is why they are
     * taken out here.
     */
    private LongSet othersHolding(String value, LongSet changing, IndWriteContext ind)
            throws RocksDBException {
        LongSet present = ind.membershipFor(value);
        present.removeAll(changing);
        return present;
    }
}
