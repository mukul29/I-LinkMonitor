package com.linkmonitor.master;

import com.linkmonitor.master.MasterMessagesProto.DependencyKind;
import com.linkmonitor.master.MasterMessagesProto.DependencyQuery;
import io.grpc.stub.StreamObserver;
import it.unimi.dsi.fastutil.ints.Int2ObjectOpenHashMap;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.stream.Stream;

public class PartitionSummaryServiceImpl extends PartitionSummaryServiceGrpc.PartitionSummaryServiceImplBase {
    private final Catalog catalog;

    // Dependencies considered valid, starting from every candidate in the catalog;
    // see initializeFromCatalog.
    private final HashSet<FdRef> fdRefs;
    private final HashSet<IndPairRef> indRefs;
    private final HashSet<ColumnRef> uccRefs;

    private final Int2ObjectOpenHashMap<PartitionState> partitionStates;

    // Each count summed over every partition. Kept current by applying only the difference
    // from what a partition reported last time; see applyReported.
    private final HashMap<FdRef, Long> fdViolationTotals = new HashMap<>();
    private final HashMap<ColumnRef, Long> distinctTotals = new HashMap<>();
    private final HashMap<SharedPairRef, Long> sharedTotals = new HashMap<>();
    private final HashMap<ColumnRef, Long> uccViolationTotals = new HashMap<>();

    // Per source attribute: the targets it is currently contained in (mirrors indRefs), and
    // the targets it shares at least one value with. When distinct(A) changes and shared(A, X)
    // doesn't, only these INDs can flip; see recheckInds.
    private final HashMap<ColumnRef, HashSet<ColumnRef>> validIndTargets = new HashMap<>();
    private final HashMap<ColumnRef, HashSet<ColumnRef>> sharingTargets = new HashMap<>();

    // Goes up whenever a verdict changes, so a reader can tell whether anything moved.
    private long version;

    // How many dependencies of each kind the catalog makes candidates; set once it is registered.
    private MasterMessagesProto.CandidateCounts candidateCounts = MasterMessagesProto.CandidateCounts.getDefaultInstance();

    // A snapshot that names no file lists the valid INDs only while there are at most this many.
    static final int IND_LIST_LIMIT = 10_000;

    private PartitionSummaryServiceImpl(Catalog catalog) {
        this.catalog = catalog;
        this.partitionStates = new Int2ObjectOpenHashMap<>();
        this.fdRefs = new HashSet<>();
        this.indRefs = new HashSet<>();
        this.uccRefs = new HashSet<>();
    }

    /**
     * The only way to build the service, so the catalog wiring can't be left out: the valid
     * sets are seeded from the catalog when the producer registers it.
     */
    static PartitionSummaryServiceImpl create(Catalog catalog) {
        PartitionSummaryServiceImpl service = new PartitionSummaryServiceImpl(catalog);
        catalog.onRegistered(service::initializeFromCatalog);
        return service;
    }

    /**
     * Called when the producer registers the catalog, before it sends any data. Assumes a
     * fresh start, where no partition has reported data yet: with no data, nothing has been
     * violated, so every candidate starts out valid. Only the dependency types the run
     * profiles are seeded.
     */
    private synchronized void initializeFromCatalog() {
        if (catalog.profiles(DependencyKind.FD)) fdRefs.addAll(getFdRefCandidates());
        if (catalog.profiles(DependencyKind.IND)) {
            for (IndPairRef ref : getIndRefCandidates()) {
                indRefs.add(ref);
                validIndTargets.computeIfAbsent(ref.source(), k -> new HashSet<>()).add(ref.target());
            }
        }
        if (catalog.profiles(DependencyKind.UCC)) uccRefs.addAll(getUccRefCandidates());
        // Every candidate is valid at this point, so the valid sets hold exactly the candidates.
        candidateCounts = MasterMessagesProto.CandidateCounts.newBuilder()
                .setFds(fdRefs.size())
                .setInds(indRefs.size())
                .setUccs(uccRefs.size())
                .build();
        version++;
        System.out.println("[master] assuming valid: " + fdRefs.size() + " FD, "
                + indRefs.size() + " IND, " + uccRefs.size() + " UCC");
    }

    // Copies taken under the lock, so callers can hold on to them while reports keep arriving.
    synchronized Set<FdRef> validFds() {
        return Set.copyOf(fdRefs);
    }

    synchronized Set<IndPairRef> validInds() {
        return Set.copyOf(indRefs);
    }

    synchronized Set<ColumnRef> validUccs() {
        return Set.copyOf(uccRefs);
    }

    /** The snapshot for a query that names no file. */
    MasterMessagesProto.DependencySnapshot snapshot() {
        return snapshot(DependencyQuery.getDefaultInstance());
    }

    /**
     * The catalog, how many candidates each kind has, how many INDs are valid, every valid FD
     * and UCC, and the valid INDs the query asks for (see listedInds).
     */
    synchronized MasterMessagesProto.DependencySnapshot snapshot(DependencyQuery query) {
        MasterMessagesProto.DependencySnapshot.Builder builder = MasterMessagesProto.DependencySnapshot.newBuilder()
                .setVersion(version)
                .setCatalog(catalog.toSnapshot())
                .setCandidates(candidateCounts)
                .setIndCount(indRefs.size());

        fdRefs.stream().sorted().forEach(ref -> builder.addFds(MasterMessagesProto.FdDependency.newBuilder()
                .setFileId(ref.fileId())
                .setLhsColumnId(ref.lhsColumnId())
                .setRhsColumnId(ref.rhsColumnId())));
        listedInds(query).sorted().forEach(ref -> builder.addInds(MasterMessagesProto.IndDependency.newBuilder()
                .setSrcFileId(ref.srcFile())
                .setSrcColumnId(ref.srcCol())
                .setTgtFileId(ref.tgtFile())
                .setTgtColumnId(ref.tgtCol())));
        uccRefs.stream().sorted().forEach(ref -> builder.addUccs(MasterMessagesProto.UccDependency.newBuilder()
                .setFileId(ref.fileId())
                .setColumnId(ref.columnId())));

        return builder.build();
    }

    /**
     * Every pair of columns is an IND candidate, so on a wide dataset millions can be valid
     * (MusicBrainz starts with 1,111,970). With a file, the INDs whose source or target lies in
     * it are listed; without one, all of them while there are at most IND_LIST_LIMIT, else none.
     */
    private Stream<IndPairRef> listedInds(DependencyQuery query) {
        if (query.hasIndFileId()) {
            int fileId = query.getIndFileId();
            return indRefs.stream().filter(ref -> ref.srcFile() == fileId || ref.tgtFile() == fileId);
        }
        return indRefs.size() <= IND_LIST_LIMIT ? indRefs.stream() : Stream.empty();
    }

    @Override
    public void getDependencies(
            DependencyQuery request,
            StreamObserver<MasterMessagesProto.DependencySnapshot> responseObserver) {
        responseObserver.onNext(snapshot(request));
        responseObserver.onCompleted();
    }

    /**
     * Synchronized because gRPC dispatches reports concurrently, and partition state lives in
     * plain maps. A report lists every entry once, when a consumer is assigned the partition,
     * and afterwards only the entries that changed since its previous report; each listed entry
     * replaces the value stored for it (see applyReported), and the rest keep theirs. Reports
     * therefore stay small however much state a partition holds, and the lock is held briefly.
     */
    @Override
    public synchronized void reportPartitionSummary(
            MasterMessagesProto.AggregatedPartitionData request,
            StreamObserver<MasterMessagesProto.Ack> responseObserver) {

        int partitionId = request.getPartitionId();

        if (!partitionStates.containsKey(partitionId)) {
            initializePartitionToRefViolations(partitionId);
        }
    
        System.out.println("[master] received summary for partition " + partitionId);
        // Counts for a type the run doesn't profile are ignored: that type was never seeded,
        // so rechecking it would report dependencies nobody asked for.
        boolean fd = catalog.profiles(DependencyKind.FD);
        boolean ind = catalog.profiles(DependencyKind.IND);
        boolean ucc = catalog.profiles(DependencyKind.UCC);
        HashSet<FdRef> changedFdViolations = fd ? updateFdRefViolations(partitionId, request) : new HashSet<>();
        HashSet<ColumnRef> distinctGrew = new HashSet<>();
        HashSet<ColumnRef> distinctShrank = new HashSet<>();
        if (ind) updateDistinct(partitionId, request, distinctGrew, distinctShrank);
        HashSet<SharedPairRef> changedShared = ind ? updateShared(partitionId, request) : new HashSet<>();
        HashSet<ColumnRef> changedUccViolations = ucc ? updateUccRefViolations(partitionId, request) : new HashSet<>();

        // Rechecked only once every total is updated: an IND verdict reads both distinct and
        // shared, and one report can change both.
        TreeMap<FdRef, Boolean> fdFlips = recheckFds(changedFdViolations);
        TreeMap<IndPairRef, Boolean> indFlips = recheckInds(distinctGrew, distinctShrank, changedShared);
        TreeMap<ColumnRef, Boolean> uccFlips = recheckUccs(changedUccViolations);
        if (!fdFlips.isEmpty() || !indFlips.isEmpty() || !uccFlips.isEmpty()) {
            version++;
        }
        logFlips(partitionId, fdFlips, indFlips, uccFlips);

        MasterMessagesProto.Ack ack = MasterMessagesProto.Ack.newBuilder()
                .setAccepted(true)
                .setMessage("summary recorded")
                .build();

        responseObserver.onNext(ack);
        responseObserver.onCompleted();
    }

    private HashSet<ColumnRef> updateUccRefViolations(
        int partitionId,
        MasterMessagesProto.AggregatedPartitionData partitionData) {

            HashSet<ColumnRef> changed = new HashSet<>();
            HashMap<ColumnRef, Integer> storedRefViolations = partitionStates.get(partitionId).uccViolations();

            for (int i = 0; i < partitionData.getSnapshotCount(); i++) {
                MasterMessagesProto.FileViolationSummary fileSummary = partitionData.getSnapshot(i);
                int fileId = fileSummary.getFileId();
                for (int j = 0; j < fileSummary.getViolationsCount(); j++) {
                    MasterMessagesProto.ColumnViolation violation = fileSummary.getViolations(j);
                    ColumnRef ref = new ColumnRef(fileId, violation.getColumnId());
                    if (applyReported(ref, violation.getNumber(), storedRefViolations, uccViolationTotals) != 0) {
                        changed.add(ref);
                    }
                }
            }

            return changed;
    }

    /** Applies the report's distinct counts, sorting each attribute whose total moved by direction. */
    private void updateDistinct(
        int partitionId,
        MasterMessagesProto.AggregatedPartitionData partitionData,
        HashSet<ColumnRef> grew,
        HashSet<ColumnRef> shrank) {
            HashMap<ColumnRef, Integer> storedDistinct = partitionStates.get(partitionId).distinct();

            for (MasterMessagesProto.AttrDistinct d : partitionData.getDistinctSnapshotList()) {
                ColumnRef ref = new ColumnRef(d.getFileId(), d.getColumnId());
                long difference = applyReported(ref, d.getNumber(), storedDistinct, distinctTotals);
                if (difference > 0) {
                    grew.add(ref);
                } else if (difference < 0) {
                    shrank.add(ref);
                }
            }
    }

    private HashSet<SharedPairRef> updateShared(
        int partitionId,
        MasterMessagesProto.AggregatedPartitionData partitionData) {
            HashSet<SharedPairRef> changed = new HashSet<>();
            HashMap<SharedPairRef, Integer> storedShared = partitionStates.get(partitionId).shared();

            for (MasterMessagesProto.AttrIntersection i : partitionData.getIntersectionSnapshotList()) {
                SharedPairRef pair = SharedPairRef.of(
                    new ColumnRef(i.getAFileId(), i.getAColumnId()),
                    new ColumnRef(i.getBFileId(), i.getBColumnId())
                );
                long difference = applyReported(pair, i.getNumber(), storedShared, sharedTotals);
                if (difference != 0) {
                    changed.add(pair);
                    long total = sharedTotals.get(pair);
                    if (total > 0 && total - difference <= 0) {
                        setSharing(pair, true);
                    } else if (total <= 0 && total - difference > 0) {
                        setSharing(pair, false);
                    }
                }
            }

            return changed;
    }

    /** Records whether the pair's attributes share any value, in both directions of sharingTargets. */
    private void setSharing(SharedPairRef pair, boolean sharing) {
        if (sharing) {
            sharingTargets.computeIfAbsent(pair.first(), k -> new HashSet<>()).add(pair.second());
            sharingTargets.computeIfAbsent(pair.second(), k -> new HashSet<>()).add(pair.first());
        } else {
            sharingTargets.getOrDefault(pair.first(), new HashSet<>()).remove(pair.second());
            sharingTargets.getOrDefault(pair.second(), new HashSet<>()).remove(pair.first());
        }
    }

    private HashSet<FdRef> updateFdRefViolations(
        int partitionId,
        MasterMessagesProto.AggregatedPartitionData partitionData) {
            HashSet<FdRef> changed = new HashSet<>();
            HashMap<FdRef, Integer> storedRefViolations = partitionStates.get(partitionId).fdViolations();
        
            Map<FdRef, Integer> violationTotals = new TreeMap<>();
            List<MasterMessagesProto.FdViolation> violations = partitionData.getFdViolationsList();
            for (MasterMessagesProto.FdViolation violation : violations) {
                FdRef ref = new FdRef(
                    violation.getFileId(),
                    violation.getLhsColumnId(),
                    violation.getRhsColumnId()
                );
                violationTotals.merge(ref, violation.getViolatingValues(), Integer::sum);
            }

            violationTotals.forEach((ref, violationCount) -> {
                if (applyReported(ref, violationCount, storedRefViolations, fdViolationTotals) != 0) {
                    changed.add(ref);
                }
            });

            return changed;
    }

    /**
     * Stores the value a partition reported for one key, and moves the key's total across all
     * partitions by the difference from what that partition reported last time. A key the
     * partition has never reported counts as 0, so the total stays the sum over every partition
     * without re-summing.
     *
     * @return how much the total moved; 0 if the value didn't change
     */
    private static <K> long applyReported(
        K key,
        int reported,
        HashMap<K, Integer> stored,
        HashMap<K, Long> totals) {
            Integer previous = stored.put(key, reported);
            long difference = (long) reported - (previous == null ? 0 : previous);
            if (difference != 0) {
                totals.merge(key, difference, Long::sum);
            }
            return difference;
    }

    /** An FD holds when no LHS value maps to more than one RHS value. */
    private TreeMap<FdRef, Boolean> recheckFds(HashSet<FdRef> changed) {
        TreeMap<FdRef, Boolean> flips = new TreeMap<>();
        for (FdRef ref : changed) {
            boolean holds = fdViolationTotals.getOrDefault(ref, 0L) == 0;
            if (setHolds(fdRefs, ref, holds)) {
                flips.put(ref, holds);
            }
        }
        return flips;
    }

    /** A UCC holds when no value appears more than once in the column. */
    private TreeMap<ColumnRef, Boolean> recheckUccs(HashSet<ColumnRef> changed) {
        TreeMap<ColumnRef, Boolean> flips = new TreeMap<>();
        for (ColumnRef ref : changed) {
            boolean holds = uccViolationTotals.getOrDefault(ref, 0L) == 0;
            if (setHolds(uccRefs, ref, holds)) {
                flips.put(ref, holds);
            }
        }
        return flips;
    }

    /**
     * Rechecks the INDs a report can have flipped. A subseteq X holds when distinct(A) equals
     * shared{A, X}, and shared never exceeds distinct. Every pair whose shared count changed is
     * rechecked in both directions. For the rest, a change to distinct(A) matters only as follows:
     * <ul>
     *   <li>distinct(A) grew: shared{A, X} is now below it, so only the INDs that held can flip,
     *       to violated — A's valid targets;</li>
     *   <li>distinct(A) shrank: an IND can now hold where shared{A, X} equals the new count, so
     *       the targets A shares a value with, plus its valid targets; if A is now empty it is
     *       contained in every column. Targets are every catalog column: the catalog registers
     *       before any data, so every reported attribute is in it.</li>
     * </ul>
     */
    private TreeMap<IndPairRef, Boolean> recheckInds(
        HashSet<ColumnRef> distinctGrew,
        HashSet<ColumnRef> distinctShrank,
        HashSet<SharedPairRef> changedShared) {
            TreeMap<IndPairRef, Boolean> flips = new TreeMap<>();

            for (ColumnRef source : distinctGrew) {
                for (ColumnRef target : List.copyOf(validIndTargets.getOrDefault(source, new HashSet<>()))) {
                    recheckInd(source, target, flips);
                }
            }

            for (ColumnRef source : distinctShrank) {
                Set<ColumnRef> targets = new HashSet<>();
                if (distinctTotals.getOrDefault(source, 0L) == 0) {
                    targets.addAll(catalog.columns());
                } else {
                    targets.addAll(validIndTargets.getOrDefault(source, new HashSet<>()));
                    targets.addAll(sharingTargets.getOrDefault(source, new HashSet<>()));
                }
                targets.remove(source);
                for (ColumnRef target : targets) {
                    recheckInd(source, target, flips);
                }
            }

            for (SharedPairRef pair : changedShared) {
                recheckInd(pair.first(), pair.second(), flips);
                recheckInd(pair.second(), pair.first(), flips);
            }

            return flips;
    }

    /**
     * Source subseteq target when every distinct value of the source is one it shares with the
     * target. An empty source holds vacuously.
     */
    private void recheckInd(ColumnRef source, ColumnRef target, TreeMap<IndPairRef, Boolean> flips) {
        long distinct = distinctTotals.getOrDefault(source, 0L);
        long shared = sharedTotals.getOrDefault(SharedPairRef.of(source, target), 0L);

        // Each partition reports both counts from the same state, where shared never exceeds
        // distinct, and summing across partitions keeps it that way. Seeing it means the
        // stored counts are wrong.
        if (shared > distinct) {
            System.out.println("[master] WARNING: " + label(source) + " shares " + shared
                    + " values with " + label(target) + " but holds only " + distinct);
        }

        boolean holds = distinct == shared;
        IndPairRef ref = new IndPairRef(source.fileId(), source.columnId(), target.fileId(), target.columnId());
        if (setHolds(indRefs, ref, holds)) {
            flips.put(ref, holds);
            if (holds) {
                validIndTargets.computeIfAbsent(source, k -> new HashSet<>()).add(target);
            } else {
                validIndTargets.get(source).remove(target);
            }
        }
    }

    /** Records whether ref holds; returns true if that differs from what was recorded before. */
    private static <K> boolean setHolds(HashSet<K> valid, K ref, boolean holds) {
        return holds ? valid.add(ref) : valid.remove(ref);
    }

    /** Prints only the dependencies this report made valid (+) or invalid (-). */
    private void logFlips(
        int partitionId,
        TreeMap<FdRef, Boolean> fdFlips,
        TreeMap<IndPairRef, Boolean> indFlips,
        TreeMap<ColumnRef, Boolean> uccFlips) {
            int count = fdFlips.size() + indFlips.size() + uccFlips.size();
            if (count == 0) return;

            System.out.println("[master] partition " + partitionId + ": " + count + " verdict(s) changed");
            fdFlips.forEach((ref, holds) -> System.out.println("[master]   " + (holds ? "+" : "-")
                    + " FD  " + catalog.fileName(ref.fileId()) + ": "
                    + catalog.columnName(ref.fileId(), ref.lhsColumnId()) + " -> "
                    + catalog.columnName(ref.fileId(), ref.rhsColumnId())));
            indFlips.forEach((ref, holds) -> System.out.println("[master]   " + (holds ? "+" : "-")
                    + " IND " + catalog.label(ref.srcFile(), ref.srcCol())
                    + " subseteq " + catalog.label(ref.tgtFile(), ref.tgtCol())));
            uccFlips.forEach((ref, holds) -> System.out.println("[master]   " + (holds ? "+" : "-")
                    + " UCC " + label(ref)));
    }

    private String label(ColumnRef ref) {
        return catalog.label(ref.fileId(), ref.columnId());
    }

    private HashSet<FdRef> getFdRefCandidates() {
        HashSet<FdRef> refs = new HashSet<>();
        catalog.files().forEach((fileId, fileEntry) -> {
            fileEntry.columns().forEach((lhsColId, _lhsColName) -> {
                fileEntry.columns().forEach((rhsColId, _rhsColName) -> {
                    if (!lhsColId.equals(rhsColId)) {
                        refs.add(new FdRef(fileId, lhsColId, rhsColId));
                    }
                });
            });
        });

        return refs;
    }

    private HashSet<IndPairRef> getIndRefCandidates() {
        HashSet<IndPairRef> refs = new HashSet<>();

        catalog.columns().forEach(lhsColumnRef -> {
            catalog.columns().forEach(rhsColumnRef -> {
                if (!lhsColumnRef.equals(rhsColumnRef)) {
                    refs.add(new IndPairRef(
                        lhsColumnRef.fileId(),
                        lhsColumnRef.columnId(),
                        rhsColumnRef.fileId(),
                        rhsColumnRef.columnId()
                    ));
                }
            });
        });

        return refs;
    }

    private HashSet<ColumnRef> getUccRefCandidates() {
        HashSet<ColumnRef> refs = new HashSet<>();

        catalog.columns().forEach(colRef -> {
            refs.add(colRef);
        });

        return refs;
    }

    /**
     * Creates empty state for a partition reporting for the first time. A key the partition
     * hasn't reported counts as 0.
     * @param partitionId
     */
    private void initializePartitionToRefViolations(int partitionId) {
        partitionStates.put(
            partitionId,
            new PartitionState(
                new HashMap<>(),
                new HashMap<>(),
                new HashMap<>(),
                new HashMap<>()
            )
        );
    }
}