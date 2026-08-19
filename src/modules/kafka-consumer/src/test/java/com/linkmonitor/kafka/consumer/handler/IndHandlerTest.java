package com.linkmonitor.kafka.consumer.handler;

import com.linkmonitor.kafka.consumer.AttributeRegistry;
import com.linkmonitor.kafka.consumer.LinkEventProto;
import com.linkmonitor.kafka.consumer.store.ReadCache;
import com.linkmonitor.kafka.consumer.store.StateStore;
import com.linkmonitor.kafka.consumer.store.WriteContext;
import org.junit.Test;
import org.rocksdb.RocksDBException;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;

import static org.junit.Assert.*;

public class IndHandlerTest {

    private AttributeRegistry buildRegistry(int fileId, int... cols) {
        com.linkmonitor.kafka.consumer.MasterCatalogProto.CatalogSnapshot.Builder sb = com.linkmonitor.kafka.consumer.MasterCatalogProto.CatalogSnapshot.newBuilder()
                .setProducerId("test");
        com.linkmonitor.kafka.consumer.MasterCatalogProto.FileMetadata.Builder fb = com.linkmonitor.kafka.consumer.MasterCatalogProto.FileMetadata.newBuilder()
                .setFileId(fileId)
                .setFileName("file"+fileId);
        for (int c : cols) {
            fb.addColumns(com.linkmonitor.kafka.consumer.MasterCatalogProto.ColumnMetadata.newBuilder()
                    .setColumnId(c)
                    .setName("col"+c)
                    .build());
        }
        sb.addFiles(fb.build());
        return AttributeRegistry.fromCatalog(sb.build());
    }

    @Test
    public void testSimpleSubsetAndNotSubset() throws Exception {
        Path tmp = Files.createTempDirectory("state-");
        StateStore store = new StateStore(tmp.toAbsolutePath().toString());
        try {
            ReadCache cache = new ReadCache(1000);
            Map<Long,Integer> violations = new HashMap<>();
            Map<IndHandler.PairRef,Integer> pairMissing = new HashMap<>();
            WriteContext ctx = new WriteContext(store, cache, violations, pairMissing);

            // registry with two attributes: A=(1,1) B=(1,2)
            AttributeRegistry registry = AttributeRegistry.fromCatalog(com.linkmonitor.kafka.consumer.MasterCatalogProto.CatalogSnapshot.getDefaultInstance());
            // but for convenience build registry directly
            registry = buildRegistry(1,1,2);

            IndHandler ind = new IndHandler(registry);
            UccHandler ucc = new UccHandler();
            CompositeTopicHandler composite = new CompositeTopicHandler(ucc, ind);

            // value v enters A only
            LinkEventProto.InvertedIndexDelta m1 = LinkEventProto.InvertedIndexDelta.newBuilder()
                    .setValue("v")
                    .setFileId(1)
                    .putColumnDeltas(1,1)
                    .build();
            composite.dispatch(new org.apache.kafka.clients.consumer.ConsumerRecord<>("debezium.ucc_ind",0,0L,"v", m1.toByteArray()), ctx);
            ctx.flush();

            // pairMissing(A->B) should be 1 (v in A not in B); pairMissing(B->A) should be 0
            byte[] pmAB = UccStateKeys.pairMissingKey(1,1,1,2);
            byte[] pmBA = UccStateKeys.pairMissingKey(1,2,1,1);
            assertEquals(1, UccStateKeys.decodeInt(store.get(pmAB)));
            assertEquals(0, UccStateKeys.decodeInt(store.get(pmBA)));

            // now v enters B as well
            LinkEventProto.InvertedIndexDelta m2 = LinkEventProto.InvertedIndexDelta.newBuilder()
                    .setValue("v")
                    .setFileId(1)
                    .putColumnDeltas(2,1)
                    .build();
            composite.dispatch(new org.apache.kafka.clients.consumer.ConsumerRecord<>("debezium.ucc_ind",0,1L,"v", m2.toByteArray()), ctx);
            ctx.flush();

            // now pairMissing both directions should be 0
            assertEquals(0, UccStateKeys.decodeInt(store.get(pmAB)));
            assertEquals(0, UccStateKeys.decodeInt(store.get(pmBA)));

            // v leaves A
            LinkEventProto.InvertedIndexDelta m3 = LinkEventProto.InvertedIndexDelta.newBuilder()
                    .setValue("v")
                    .setFileId(1)
                    .putColumnDeltas(1,-1)
                    .build();
            composite.dispatch(new org.apache.kafka.clients.consumer.ConsumerRecord<>("debezium.ucc_ind",0,2L,"v", m3.toByteArray()), ctx);
            ctx.flush();

            // now v in B only, so pairMissing(B->A)=1 and pairMissing(A->B)=0
            assertEquals(0, UccStateKeys.decodeInt(store.get(pmAB)));
            assertEquals(1, UccStateKeys.decodeInt(store.get(pmBA)));

        } finally {
            store.close();
        }
    }

    @Test
    public void testSelfPairsExcludedAndRepeatedPositiveNoChange() throws Exception {
        Path tmp = Files.createTempDirectory("state-");
        StateStore store = new StateStore(tmp.toAbsolutePath().toString());
        try {
            ReadCache cache = new ReadCache(1000);
            Map<Long,Integer> violations = new HashMap<>();
            Map<IndHandler.PairRef,Integer> pairMissing = new HashMap<>();
            WriteContext ctx = new WriteContext(store, cache, violations, pairMissing);

            AttributeRegistry registry = buildRegistry(1,1);
            IndHandler ind = new IndHandler(registry);
            CompositeTopicHandler composite = new CompositeTopicHandler(new UccHandler(), ind);

            // enter v into attribute A
            LinkEventProto.InvertedIndexDelta m1 = LinkEventProto.InvertedIndexDelta.newBuilder()
                    .setValue("v")
                    .setFileId(1)
                    .putColumnDeltas(1,1)
                    .build();
            composite.dispatch(new org.apache.kafka.clients.consumer.ConsumerRecord<>("debezium.ucc_ind",0,0L,"v", m1.toByteArray()), ctx);
            ctx.flush();

            // now apply positive->positive (1->2) for same attribute, should not change pairMissing
            LinkEventProto.InvertedIndexDelta m2 = LinkEventProto.InvertedIndexDelta.newBuilder()
                    .setValue("v")
                    .setFileId(1)
                    .putColumnDeltas(1,1)
                    .build();
            composite.dispatch(new org.apache.kafka.clients.consumer.ConsumerRecord<>("debezium.ucc_ind",0,1L,"v", m2.toByteArray()), ctx);
            ctx.flush();

            // pairMissing self key should never exist; ensure no PAIRMISSING entries for self
            byte[] pm = UccStateKeys.pairMissingKey(1,1,1,1);
            assertEquals(0, UccStateKeys.decodeInt(store.get(pm)));

        } finally { store.close(); }
    }

    @Test
    public void testMultipleValuesAndEmptyAttributes() throws Exception {
        Path tmp = Files.createTempDirectory("state-");
        StateStore store = new StateStore(tmp.toAbsolutePath().toString());
        try {
            ReadCache cache = new ReadCache(1000);
            Map<Long,Integer> violations = new HashMap<>();
            Map<IndHandler.PairRef,Integer> pairMissing = new HashMap<>();
            WriteContext ctx = new WriteContext(store, cache, violations, pairMissing);

            // registry: A=(1,1), B=(1,2), C=(1,3) where C remains empty
            AttributeRegistry registry = buildRegistry(1,1,2,3);
            IndHandler ind = new IndHandler(registry);
            CompositeTopicHandler composite = new CompositeTopicHandler(new UccHandler(), ind);

            // value a in A and B, value b in A only
            LinkEventProto.InvertedIndexDelta va = LinkEventProto.InvertedIndexDelta.newBuilder()
                    .setValue("a").setFileId(1).putColumnDeltas(1,1).putColumnDeltas(2,1).build();
            LinkEventProto.InvertedIndexDelta vb = LinkEventProto.InvertedIndexDelta.newBuilder()
                    .setValue("b").setFileId(1).putColumnDeltas(1,1).build();

            composite.dispatch(new org.apache.kafka.clients.consumer.ConsumerRecord<>("debezium.ucc_ind",0,0L,"a", va.toByteArray()), ctx);
            composite.dispatch(new org.apache.kafka.clients.consumer.ConsumerRecord<>("debezium.ucc_ind",0,1L,"b", vb.toByteArray()), ctx);
            ctx.flush();

            // C empty => for source C, pairMissing(C,anything)=0 because Values(C) empty
            byte[] pmCtoA = UccStateKeys.pairMissingKey(1,3,1,1);
            assertEquals(0, UccStateKeys.decodeInt(store.get(pmCtoA)));

            // For source A, target C: pairMissing(A,C) should be 2 (values a and b in A not in C)
            byte[] pmAtoC = UccStateKeys.pairMissingKey(1,1,1,3);
            assertEquals(2, UccStateKeys.decodeInt(store.get(pmAtoC)));

        } finally { store.close(); }
    }

    @Test
    public void testMultiPartitionExample() throws Exception {
        // P1: 101={A,C}, 102={A,B,C}
        // P2: 103={A,B}
        // Represent attributes: A=(1,1), B=(1,2), C=(1,3)
        AttributeRegistry registry = buildRegistry(1,1,2,3);

        // Partition 1 store
        Path tmp1 = Files.createTempDirectory("state-p1-");
        StateStore s1 = new StateStore(tmp1.toAbsolutePath().toString());
        // Partition 2 store
        Path tmp2 = Files.createTempDirectory("state-p2-");
        StateStore s2 = new StateStore(tmp2.toAbsolutePath().toString());

        try {
            ReadCache cache1 = new ReadCache(1000);
            Map<Long,Integer> violations1 = new HashMap<>();
            Map<IndHandler.PairRef,Integer> pairMissing1 = new HashMap<>();
            WriteContext ctx1 = new WriteContext(s1, cache1, violations1, pairMissing1);

            ReadCache cache2 = new ReadCache(1000);
            Map<Long,Integer> violations2 = new HashMap<>();
            Map<IndHandler.PairRef,Integer> pairMissing2 = new HashMap<>();
            WriteContext ctx2 = new WriteContext(s2, cache2, violations2, pairMissing2);

            IndHandler ind1 = new IndHandler(registry);
            IndHandler ind2 = new IndHandler(registry);
            CompositeTopicHandler c1 = new CompositeTopicHandler(new UccHandler(), ind1);
            CompositeTopicHandler c2 = new CompositeTopicHandler(new UccHandler(), ind2);

            // P1: process 101: A,C (two separate records)
            LinkEventProto.InvertedIndexDelta r101a = LinkEventProto.InvertedIndexDelta.newBuilder().setValue("101").setFileId(1).putColumnDeltas(1,1).putColumnDeltas(3,1).build();
            c1.dispatch(new org.apache.kafka.clients.consumer.ConsumerRecord<>("debezium.ucc_ind",0,0L,"101", r101a.toByteArray()), ctx1);
            ctx1.flush();
            // process 102: A,B,C
            LinkEventProto.InvertedIndexDelta r102 = LinkEventProto.InvertedIndexDelta.newBuilder().setValue("102").setFileId(1).putColumnDeltas(1,1).putColumnDeltas(2,1).putColumnDeltas(3,1).build();
            c1.dispatch(new org.apache.kafka.clients.consumer.ConsumerRecord<>("debezium.ucc_ind",0,1L,"102", r102.toByteArray()), ctx1);
            ctx1.flush();

            // P2: process 103: A,B
            LinkEventProto.InvertedIndexDelta r103 = LinkEventProto.InvertedIndexDelta.newBuilder().setValue("103").setFileId(1).putColumnDeltas(1,1).putColumnDeltas(2,1).build();
            c2.dispatch(new org.apache.kafka.clients.consumer.ConsumerRecord<>("debezium.ucc_ind",1,0L,"103", r103.toByteArray()), ctx2);
            ctx2.flush();

            // Load pairMissing maps from both partitions
            Map<IndHandler.PairRef,Integer> p1 = IndHandler.loadPairMissing(s1);
            Map<IndHandler.PairRef,Integer> p2 = IndHandler.loadPairMissing(s2);

            // In P1 local pairMissing(A,C)=0 (since all A's in P1 also in C there), in P2 local pairMissing(A,C)=1 (value 103 in A but not in C)
            IndHandler.PairRef aC = new IndHandler.PairRef(1,1,1,3);
            int p1val = p1.getOrDefault(aC, 0);
            int p2val = p2.getOrDefault(aC, 0);
            assertEquals(0, p1val);
            assertEquals(1, p2val);

            // Global should be sum = 1
            int global = p1val + p2val;
            assertEquals(1, global);

        } finally { s1.close(); s2.close(); }
    }
}
