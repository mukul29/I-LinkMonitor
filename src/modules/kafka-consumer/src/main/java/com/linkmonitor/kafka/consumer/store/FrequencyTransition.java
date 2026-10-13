package com.linkmonitor.kafka.consumer.store;

/** Simple bean representing an old->new frequency transition. */
public final class FrequencyTransition {
    public final int oldCount;
    public final int newCount;

    public FrequencyTransition(int oldCount, int newCount) {
        this.oldCount = oldCount;
        this.newCount = newCount;
    }
}
