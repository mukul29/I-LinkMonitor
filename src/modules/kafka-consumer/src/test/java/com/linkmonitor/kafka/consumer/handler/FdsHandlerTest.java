package com.linkmonitor.kafka.consumer.handler;

import com.linkmonitor.kafka.consumer.LinkEventProto.FdRecord;
import com.linkmonitor.kafka.consumer.handler.fds.FdsHandler;
import com.linkmonitor.kafka.consumer.handler.fds.FdsKeys;
import com.linkmonitor.kafka.consumer.handler.fds.FdsWriteContext;
import com.linkmonitor.kafka.consumer.store.ReadCache;
import com.linkmonitor.kafka.consumer.store.StateStore;
import com.linkmonitor.kafka.consumer.store.WriteContext;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.io.File;
import java.nio.file.Files;
import java.util.HashMap;
import java.util.Map;

import static org.junit.Assert.*;

/**
 * Tests for the Real-Time FD Validation Logic and RocksDB Buckets.
 *
 * Verifies the flowchart and logic summary table:
 * 1. pair_count(a, b) updates (+/- delta)
 * 2. distinct_targets(a) transitions and boundaries (1 <-> 2)
 * 3. violations(A -> B) increments/decrements
 * 4. FD validity verdict (violations == 0)
 * 5. Bucket 1 (FD_ROW) snapshot storage and deletion
 */
public class FdsHandlerTest {

    private static final int FILE_ID = 1;
    private static final int COL_A = 1; // LHS determinant (A)
    private static final int COL_B = 2; // RHS dependent (B)
    private static final int COL_C = 3; // RHS dependent (C)

    private File tempDir;
    private StateStore store;
    private WriteContext ctx;
    private FdsHandler handler;
    private long offset = 0;

    @Before
    public void setUp() throws Exception {
        tempDir = Files.createTempDirectory("fds-test-").toFile();
        store = new StateStore(tempDir.getAbsolutePath());
        ctx = new WriteContext(store, new ReadCache(1000), new HashMap<>(), new HashMap<>(), new HashMap<>());
        handler = new FdsHandler();
    }

    @After
    public void tearDown() {
        ctx.close();
        store.close();
        deleteRecursive(tempDir);
    }

    private void deleteRecursive(File file) {
        if (file.isDirectory()) {
            File[] files = file.listFiles();
            if (files != null) {
                for (File f : files) deleteRecursive(f);
            }
        }
        file.delete();
    }

    private void sendRecord(int lhsCol, String lhsVal, Map<Integer, String> rhsCols, boolean isDelete) {
        FdRecord msg = FdRecord.newBuilder()
                .setFileId(FILE_ID)
                .setLhsColumnId(lhsCol)
                .setLhsValue(lhsVal)
                .putAllRhsColumns(rhsCols)
                .setIsDelete(isDelete)
                .build();

        ConsumerRecord<String, byte[]> record = new ConsumerRecord<>(
                "debezium.fds", 0, offset++, lhsCol + ":" + lhsVal, msg.toByteArray());

        handler.dispatch(record, ctx);
    }

    /**
     * Test Case 1: First occurrence of (a, b)
     * pair_count(a, b): 0 -> 1
     * distinct_targets(a): 0 -> 1
     * Boundary triggered: None (targets <= 1)
     * violations(A -> B): 0 -> 0 (Valid for a)
     */
    @Test
    public void testFirstOccurrence_validFd() throws Exception {
        FdsWriteContext fds = ctx.fds();

        sendRecord(COL_A, "s", Map.of(COL_B, "c"), false);

        assertEquals("pair_count(s, c) should be 1", 1,
                fds.getPairCount(FILE_ID, COL_A, COL_B, "s", "c"));
        assertEquals("distinct_targets(s) should be 1", 1,
                fds.getDistinctTargets(FILE_ID, COL_A, COL_B, "s"));
        assertEquals("violations(A -> B) should be 0", 0,
                fds.getViolationCount(FILE_ID, COL_A, COL_B));
        assertTrue("FD A -> B should be valid", fds.isFdValid(FILE_ID, COL_A, COL_B));
    }

    /**
     * Test Case 2: Conflicting (a, b2) inserted
     * pair_count(a, b2): 0 -> 1
     * distinct_targets(a): 1 -> 2
     * Boundary triggered: Crossed 1 -> 2
     * violations(A -> B): +1 Violation (FD broken by a)
     */
    @Test
    public void testConflictingInsert_breaksFd() throws Exception {
        FdsWriteContext fds = ctx.fds();

        // Row 1: A=s, B=c
        sendRecord(COL_A, "s", Map.of(COL_B, "c"), false);
        assertTrue(fds.isFdValid(FILE_ID, COL_A, COL_B));

        // Row 2: A=s, B=x (conflict!)
        sendRecord(COL_A, "s", Map.of(COL_B, "x"), false);

        assertEquals("distinct_targets(s) should now be 2", 2,
                fds.getDistinctTargets(FILE_ID, COL_A, COL_B, "s"));
        assertEquals("violations(A -> B) should be 1", 1,
                fds.getViolationCount(FILE_ID, COL_A, COL_B));
        assertFalse("FD A -> B should be BROKEN", fds.isFdValid(FILE_ID, COL_A, COL_B));
    }

    /**
     * Test Case 3: Duplicate of (a, b) inserted
     * pair_count(a, b): 1 -> 2
     * distinct_targets(a): 2 -> 2 (no change)
     * Boundary triggered: None
     * violations(A -> B): No change (Already counted)
     */
    @Test
    public void testDuplicateInsert_noViolationChange() throws Exception {
        FdsWriteContext fds = ctx.fds();

        // Row 1: A=s, B=c
        sendRecord(COL_A, "s", Map.of(COL_B, "c"), false);
        // Row 2: A=s, B=x (breaks FD)
        sendRecord(COL_A, "s", Map.of(COL_B, "x"), false);
        assertEquals(1, fds.getViolationCount(FILE_ID, COL_A, COL_B));

        // Row 3: A=s, B=c (duplicate of row 1)
        sendRecord(COL_A, "s", Map.of(COL_B, "c"), false);

        assertEquals("pair_count(s, c) should be 2", 2,
                fds.getPairCount(FILE_ID, COL_A, COL_B, "s", "c"));
        assertEquals("distinct_targets(s) should remain 2", 2,
                fds.getDistinctTargets(FILE_ID, COL_A, COL_B, "s"));
        assertEquals("violations(A -> B) should remain 1", 1,
                fds.getViolationCount(FILE_ID, COL_A, COL_B));
        assertFalse(fds.isFdValid(FILE_ID, COL_A, COL_B));
    }

    /**
     * Test Case 4: Non-last delete of duplicate (a, b)
     * pair_count(a, b): 2 -> 1
     * distinct_targets(a): 2 -> 2 (no change)
     * Boundary triggered: None
     * violations(A -> B): No change
     */
    @Test
    public void testDuplicateDelete_noViolationChange() throws Exception {
        FdsWriteContext fds = ctx.fds();

        sendRecord(COL_A, "s", Map.of(COL_B, "c"), false);
        sendRecord(COL_A, "s", Map.of(COL_B, "x"), false);
        sendRecord(COL_A, "s", Map.of(COL_B, "c"), false); // duplicate count=2
        assertEquals(1, fds.getViolationCount(FILE_ID, COL_A, COL_B));

        // Delete one of the duplicate (s, c)
        sendRecord(COL_A, "s", Map.of(COL_B, "c"), true);

        assertEquals("pair_count(s, c) should drop to 1", 1,
                fds.getPairCount(FILE_ID, COL_A, COL_B, "s", "c"));
        assertEquals("distinct_targets(s) should still be 2 (c and x)", 2,
                fds.getDistinctTargets(FILE_ID, COL_A, COL_B, "s"));
        assertEquals("violations(A -> B) should still be 1", 1,
                fds.getViolationCount(FILE_ID, COL_A, COL_B));
        assertFalse(fds.isFdValid(FILE_ID, COL_A, COL_B));
    }

    /**
     * Test Case 5: Conflicting (a, b2) deleted
     * pair_count(a, b2): 1 -> 0
     * distinct_targets(a): 2 -> 1
     * Boundary triggered: Crossed 2 -> 1
     * violations(A -> B): -1 Violation (FD restored!)
     */
    @Test
    public void testConflictingDelete_restoresFd() throws Exception {
        FdsWriteContext fds = ctx.fds();

        sendRecord(COL_A, "s", Map.of(COL_B, "c"), false);
        sendRecord(COL_A, "s", Map.of(COL_B, "x"), false);
        assertEquals(1, fds.getViolationCount(FILE_ID, COL_A, COL_B));
        assertFalse(fds.isFdValid(FILE_ID, COL_A, COL_B));

        // Delete conflicting row (s, x)
        sendRecord(COL_A, "s", Map.of(COL_B, "x"), true);

        assertEquals("pair_count(s, x) should be 0", 0,
                fds.getPairCount(FILE_ID, COL_A, COL_B, "s", "x"));
        assertEquals("distinct_targets(s) should drop to 1", 1,
                fds.getDistinctTargets(FILE_ID, COL_A, COL_B, "s"));
        assertEquals("violations(A -> B) should be 0", 0,
                fds.getViolationCount(FILE_ID, COL_A, COL_B));
        assertTrue("FD A -> B should be RESTORED to valid", fds.isFdValid(FILE_ID, COL_A, COL_B));
    }

    /**
     * Test Case 6: Multiple conflicting targets (b1, b2, b3)
     * Inserting a 3rd distinct target (2 -> 3) does not increment violation again.
     * Deleting the 3rd target (3 -> 2) does not resolve the conflict.
     * Only dropping from 2 -> 1 restores the FD.
     */
    @Test
    public void testMultipleConflicts_andMultiStepResolution() throws Exception {
        FdsWriteContext fds = ctx.fds();

        // 1st target: 0 -> 1 distinct targets (violations = 0)
        sendRecord(COL_A, "s", Map.of(COL_B, "c"), false);
        assertEquals(0, fds.getViolationCount(FILE_ID, COL_A, COL_B));

        // 2nd target: 1 -> 2 distinct targets (violations = 1)
        sendRecord(COL_A, "s", Map.of(COL_B, "x"), false);
        assertEquals(1, fds.getViolationCount(FILE_ID, COL_A, COL_B));

        // 3rd target: 2 -> 3 distinct targets (violations remains 1)
        sendRecord(COL_A, "s", Map.of(COL_B, "y"), false);
        assertEquals(3, fds.getDistinctTargets(FILE_ID, COL_A, COL_B, "s"));
        assertEquals("violations should remain 1", 1, fds.getViolationCount(FILE_ID, COL_A, COL_B));

        // Delete 3rd target (s, y): 3 -> 2 distinct targets (violations remains 1)
        sendRecord(COL_A, "s", Map.of(COL_B, "y"), true);
        assertEquals(2, fds.getDistinctTargets(FILE_ID, COL_A, COL_B, "s"));
        assertEquals("violations should remain 1", 1, fds.getViolationCount(FILE_ID, COL_A, COL_B));
        assertFalse(fds.isFdValid(FILE_ID, COL_A, COL_B));

        // Delete 2nd target (s, x): 2 -> 1 distinct targets (boundary crossed: violations -> 0)
        sendRecord(COL_A, "s", Map.of(COL_B, "x"), true);
        assertEquals(1, fds.getDistinctTargets(FILE_ID, COL_A, COL_B, "s"));
        assertEquals("violations should be 0", 0, fds.getViolationCount(FILE_ID, COL_A, COL_B));
        assertTrue(fds.isFdValid(FILE_ID, COL_A, COL_B));

        // Delete last target (s, c): 1 -> 0 distinct targets (violations remains 0)
        sendRecord(COL_A, "s", Map.of(COL_B, "c"), true);
        assertEquals(0, fds.getDistinctTargets(FILE_ID, COL_A, COL_B, "s"));
        assertEquals("violations should remain 0", 0, fds.getViolationCount(FILE_ID, COL_A, COL_B));
        assertTrue(fds.isFdValid(FILE_ID, COL_A, COL_B));
    }

    /**
     * Test Case 7: Multiple LHS values (a1 and a2) violating the same FD
     */
    @Test
    public void testMultipleLhsValues_violationsAggregated() throws Exception {
        FdsWriteContext fds = ctx.fds();

        // LHS "s" has conflict: s -> c and s -> x
        sendRecord(COL_A, "s", Map.of(COL_B, "c"), false);
        sendRecord(COL_A, "s", Map.of(COL_B, "x"), false);
        assertEquals(1, fds.getViolationCount(FILE_ID, COL_A, COL_B));

        // LHS "t" has conflict: t -> 1 and t -> 2
        sendRecord(COL_A, "t", Map.of(COL_B, "1"), false);
        sendRecord(COL_A, "t", Map.of(COL_B, "2"), false);
        assertEquals("violations should be 2 (both s and t violate)", 2,
                fds.getViolationCount(FILE_ID, COL_A, COL_B));

        // Resolve conflict for "s"
        sendRecord(COL_A, "s", Map.of(COL_B, "x"), true);
        assertEquals("violations should drop to 1", 1,
                fds.getViolationCount(FILE_ID, COL_A, COL_B));
        assertFalse(fds.isFdValid(FILE_ID, COL_A, COL_B));

        // Resolve conflict for "t"
        sendRecord(COL_A, "t", Map.of(COL_B, "2"), true);
        assertEquals("violations should drop to 0", 0,
                fds.getViolationCount(FILE_ID, COL_A, COL_B));
        assertTrue(fds.isFdValid(FILE_ID, COL_A, COL_B));
    }

    /**
     * Test Case 8: Bucket 1 Tabular Row Snapshot
     * Only the leftmost column (lhsColId < all rhsColIds) writes the row snapshot.
     * When isDelete=true, leftmost column deletes the row snapshot.
     */
    @Test
    public void testBucket1_RowSnapshot() throws Exception {
        FdsWriteContext fds = ctx.fds();

        // Leftmost column: COL_A (1) < COL_B (2) and COL_C (3)
        sendRecord(COL_A, "valA", Map.of(COL_B, "valB", COL_C, "valC"), false);

        Map<Integer, String> storedRow = fds.getRow(FILE_ID, COL_A, "valA");
        assertNotNull("Bucket 1 row snapshot should be stored", storedRow);
        assertEquals("valB", storedRow.get(COL_B));
        assertEquals("valC", storedRow.get(COL_C));

        // Non-leftmost column: COL_B (2) > COL_A (1) -> should not write Bucket 1 row
        sendRecord(COL_B, "valB", Map.of(COL_A, "valA", COL_C, "valC"), false);
        assertNull("Non-leftmost column should not create row snapshot under COL_B",
                fds.getRow(FILE_ID, COL_B, "valB"));

        // Delete leftmost row: should remove Bucket 1 snapshot
        sendRecord(COL_A, "valA", Map.of(COL_B, "valB", COL_C, "valC"), true);
        assertNull("Bucket 1 row snapshot should be deleted",
                fds.getRow(FILE_ID, COL_A, "valA"));
    }

    /**
     * Test Case 9: Persistence across WriteContext flush and reopen
     */
    @Test
    public void testPersistenceAcrossFlush() throws Exception {
        sendRecord(COL_A, "s", Map.of(COL_B, "c"), false);
        sendRecord(COL_A, "s", Map.of(COL_B, "x"), false);
        ctx.flush();
        ctx.close();

        // Reopen new WriteContext over the same store
        try (WriteContext newCtx = new WriteContext(store, new ReadCache(1000),
                new HashMap<>(), new HashMap<>(), new HashMap<>())) {
            FdsWriteContext fds = newCtx.fds();
            assertEquals(1, fds.getPairCount(FILE_ID, COL_A, COL_B, "s", "c"));
            assertEquals(1, fds.getPairCount(FILE_ID, COL_A, COL_B, "s", "x"));
            assertEquals(2, fds.getDistinctTargets(FILE_ID, COL_A, COL_B, "s"));
            assertEquals(1, fds.getViolationCount(FILE_ID, COL_A, COL_B));
            assertFalse(fds.isFdValid(FILE_ID, COL_A, COL_B));
        }
    }

    @Test
    public void testLogFdCandidates() throws Exception {
        sendRecord(COL_A, "s", Map.of(COL_B, "c"), false);
        ctx.flush();
        com.linkmonitor.kafka.consumer.handler.common.PartitionStateLoader.logFdCandidates(
                new org.apache.kafka.common.TopicPartition("debezium.fds", 0), store);
    }
}

