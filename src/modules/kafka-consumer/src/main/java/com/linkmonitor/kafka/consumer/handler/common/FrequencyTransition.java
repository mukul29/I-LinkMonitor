package com.linkmonitor.kafka.consumer.handler.common;

/**
 * One count key's count before and after its latest update in this batch. The UCC and IND
 * handlers read it right after the frequency pass, so for them it is the change the message
 * they are handling made.
 */
public final class FrequencyTransition {

    private int oldCount;
    private int newCount;

    FrequencyTransition(int count) {
        this.oldCount = count;
        this.newCount = count;
    }

    /** Applies one update: the current count becomes the old one, and the new one is floored at 0. */
    void apply(int delta) {
        oldCount = newCount;
        newCount = Math.max(0, newCount + delta);
    }

    public int oldCount() {
        return oldCount;
    }

    public int newCount() {
        return newCount;
    }
}
