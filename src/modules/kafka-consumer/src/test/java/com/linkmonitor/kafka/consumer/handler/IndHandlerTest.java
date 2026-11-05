package com.linkmonitor.kafka.consumer.handler;

import com.linkmonitor.kafka.consumer.LinkEventProto.InvertedIndexDelta;
import com.linkmonitor.kafka.consumer.handler.common.TopicHandler;
import com.linkmonitor.kafka.consumer.handler.ind.IndHandler;
import com.linkmonitor.kafka.consumer.handler.ucc.UccHandler;

import org.junit.Test;

import static com.linkmonitor.kafka.consumer.handler.TestPartition.subsetOf;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * Unary IND bookkeeping. Attributes are (file, column); A, B and C below are columns of
 * file 1 unless a test says otherwise.
 */
public class IndHandlerTest {

    private static final int F = 1, A = 1, B = 2, C = 3;

    @SuppressWarnings("unchecked")
    private static TestPartition partition() throws Exception {
        return new TestPartition(new UccHandler(), new IndHandler());
    }

    /** A value in A alone, then in both, then in B alone — inclusion follows it each way. */
    @Test
    public void inclusionTracksValuesEnteringAndLeaving() throws Exception {
        try (TestPartition p = partition()) {
            p.send("v", F, A, 1).flush();
            assertFalse("B holds nothing, so nothing is contained in it", subsetOf(F, A, F, B, p));
            assertFalse("B holds nothing, so it is contained in nothing", subsetOf(F, B, F, A, p));

            p.send("v", F, B, 1).flush();
            assertTrue("both hold v", subsetOf(F, A, F, B, p));
            assertTrue("both hold v", subsetOf(F, B, F, A, p));

            p.send("v", F, A, -1).flush();
            assertFalse("A no longer holds v", subsetOf(F, A, F, B, p));
            assertFalse("B holds v, A does not", subsetOf(F, B, F, A, p));
            assertEquals("the shared value is gone", 0, p.sharedBy(F, A, F, B));
            assertEquals(0, p.distinctOf(F, A));
        }
    }

    /** Counts move on the 0/1 boundary only — a value going 1 -> 2 changes nothing. */
    @Test
    public void repeatedOccurrencesOfTheSameValueChangeNothing() throws Exception {
        try (TestPartition p = partition()) {
            p.send("v", F, A, 1).flush();
            int held = p.distinctOf(F, A);

            p.send("v", F, A, 1).flush();

            assertEquals("a second row with the same value adds no distinct value",
                    held, p.distinctOf(F, A));
            assertEquals("an attribute never pairs with itself", 0, p.sharedBy(F, A, F, A));
        }
    }

    /** Columns of one record gain the value together, and must still count as sharing it. */
    @Test
    public void columnsGainingAValueInTheSameRecordShareIt() throws Exception {
        try (TestPartition p = partition()) {
            p.send("a", F, A, 1, B, 1).flush();

            assertEquals(1, p.sharedBy(F, A, F, B));
            assertTrue(subsetOf(F, A, F, B, p));
            assertTrue(subsetOf(F, B, F, A, p));
        }
    }

    /** An attribute no value ever reaches contains nothing and is contained by nothing. */
    @Test
    public void attributesThatNeverAppearAreNotInclusions() throws Exception {
        try (TestPartition p = partition()) {
            p.send("a", F, A, 1, B, 1).send("b", F, A, 1).flush();

            assertEquals(2, p.distinctOf(F, A));
            assertEquals(1, p.distinctOf(F, B));
            assertTrue("every value of B is in A", subsetOf(F, B, F, A, p));
            assertFalse("A also holds b, which B lacks", subsetOf(F, A, F, B, p));

            assertEquals("C was never seen", 0, p.distinctOf(F, C));
            assertFalse("an empty attribute is not reported as contained", subsetOf(F, C, F, A, p));
            assertFalse("nothing is contained in an empty attribute", subsetOf(F, A, F, C, p));
        }
    }

    /**
     * The case that matters most: an inclusion that holds in one partition but not globally.
     *
     * Values reach partitions by hash of the value alone, so a partition sees an arbitrary
     * slice and may never encounter a given attribute. Partition 2 below never sees C, which
     * must not make C look like a superset of A.
     */
    @Test
    public void inclusionMustHoldAcrossEveryPartition() throws Exception {
        try (TestPartition p1 = partition(); TestPartition p2 = partition()) {
            // partition 1: "101" and "102" land in A, B and C alike
            p1.send("101", F, A, 1, B, 1, C, 1).send("102", F, A, 1, B, 1, C, 1);
            p1.flush();

            // partition 2: "103" reaches A and B only — C has no values here at all
            p2.send("103", F, A, 1, B, 1);
            p2.flush();

            assertTrue("within partition 1 alone, every value of A is also in C",
                    subsetOf(F, A, F, C, p1));
            assertFalse("but globally A holds 103, which C lacks",
                    subsetOf(F, A, F, C, p1, p2));
            assertTrue("A and B hold the same values everywhere",
                    subsetOf(F, A, F, B, p1, p2));
            assertTrue("C's values are all in A", subsetOf(F, C, F, A, p1, p2));
        }
    }

    /** Inclusions span files; an attribute is (file, column), not column alone. */
    @Test
    public void inclusionsSpanFiles() throws Exception {
        try (TestPartition p = partition()) {
            p.send("x", 1, A, 1).send("x", 2, A, 1).send("y", 2, A, 1);
            p.flush();

            assertTrue("file 1 col A holds only x, which file 2 col A also has",
                    subsetOf(1, A, 2, A, p));
            assertFalse("file 2 col A also holds y", subsetOf(2, A, 1, A, p));
        }
    }

    /** IND bookkeeping does not depend on the UCC handler running alongside it. */
    @Test
    public void worksWithoutTheUccHandler() throws Exception {
        @SuppressWarnings("unchecked")
        TopicHandler<InvertedIndexDelta>[] indOnly = new TopicHandler[]{ new IndHandler() };

        try (TestPartition p = new TestPartition(indOnly)) {
            p.send("100", F, A, 1, B, 1).send("200", F, A, 1);
            p.flush();

            assertFalse("A holds 200, which B lacks", subsetOf(F, A, F, B, p));
            assertTrue("B holds only 100, which A has", subsetOf(F, B, F, A, p));
        }
    }
}
