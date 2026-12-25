package org.example.raft.service;

import org.example.raft.enums.NodeStatus;
import org.example.raft.nodes.NodeView;
import org.example.raft.protocol.Command;
import org.example.raft.protocol.Receipt;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Runs real node threads on the in-memory network with short timeouts. No Spring context needed. */
class ClusterServiceTest {
    private static final long WAIT_MS = 5_000;

    private ClusterService cluster;
    private final ElectionSafetyMonitor monitor = new ElectionSafetyMonitor();

    @BeforeEach
    void setUp() {
        cluster = new ClusterService(20, 100, 200, 3_000);
        cluster.start();
        monitor.start();
    }

    @AfterEach
    void tearDown() {
        monitor.stop();
        cluster.close();
        assertNull(monitor.violation.get(), () -> "Election safety violated: " + monitor.violation.get());
    }

    @Test
    void requiresStartedCluster() {
        ClusterService notStarted = new ClusterService(20, 100, 200, 1_000);
        ClusterException e = assertThrows(ClusterException.class, notStarted::addNode);
        assertEquals(ClusterException.Reason.NOT_STARTED, e.reason());
    }

    @Test
    void noLeaderAndUnknownNodeAreReportedNotThrownAsServerErrors() {
        assertEquals(Optional.empty(), cluster.getLeader());
        ClusterException e = assertThrows(ClusterException.class, () -> cluster.suspendNode("42"));
        assertEquals(ClusterException.Reason.NOT_FOUND, e.reason());
    }

    @Test
    void singleNodeElectsItselfAndCommits() {
        String id = cluster.addNode();
        String leader = awaitStableLeader();
        assertEquals(id, leader);

        Receipt receipt = cluster.submit(set("job-1", "worker-a"));
        assertEquals(id, receipt.leaderId());
        assertEquals("worker-a", cluster.getNode(id).state().get("job-1"));
    }

    @Test
    void threeNodesAgreeOnOneLeaderAndReplicateCommands() {
        List<String> ids = addNodes(3);
        String leader = awaitStableLeader();
        assertTrue(ids.contains(leader));
        ids.forEach(id -> assertEquals(ids, cluster.getNode(id).members(), "membership on node " + id));

        cluster.submit(set("job-1", "worker-a"));
        cluster.submit(set("job-2", "worker-b"));
        cluster.submit(new Command(Command.Op.DELETE, "job-1", null));

        awaitAllRunningNodesHave(Map.of("job-2", "worker-b"));
    }

    @Test
    void newLeaderTakesOverWhenLeaderCrashes_andOldLeaderCatchesUpWhenResumed() {
        addNodes(3);
        String oldLeader = awaitStableLeader();
        long oldTerm = cluster.getNode(oldLeader).term();
        cluster.submit(set("before", "1"));

        cluster.suspendNode(oldLeader);
        assertEquals(NodeStatus.STOPPED, cluster.getNode(oldLeader).status());
        assertFalse(cluster.getAllLiveNodes().contains(oldLeader));

        String newLeader = awaitStableLeader();
        assertNotEquals(oldLeader, newLeader);
        assertTrue(cluster.getNode(newLeader).term() > oldTerm);

        cluster.submit(set("after", "2")); // 2 of 3 is still a majority
        cluster.resumeNode(oldLeader);
        awaitAllRunningNodesHave(Map.of("before", "1", "after", "2"));
        assertTrue(cluster.getAllLiveNodes().contains(oldLeader));
    }

    @Test
    void minorityCannotCommit() {
        List<String> ids = addNodes(3);
        String leader = awaitStableLeader();
        ids.stream().filter(id -> !id.equals(leader)).forEach(cluster::suspendNode);

        // CheckQuorum: a leader that cannot reach a majority steps down instead of leading forever.
        await("leader to step down", () -> cluster.getLeader().isEmpty());
        ClusterException e = assertThrows(ClusterException.class, () -> cluster.submit(set("lost", "x")));
        assertTrue(e.reason() == ClusterException.Reason.UNAVAILABLE
                || e.reason() == ClusterException.Reason.OUTCOME_UNKNOWN, e.reason().toString());
        assertNull(cluster.getNode(leader).state().get("lost"));
    }

    @Test
    void isolatedLeaderStepsDown_majorityElectsNewLeader_andLogsConvergeAfterHeal() {
        addNodes(5);
        String oldLeader = awaitStableLeader();
        cluster.submit(set("before", "1"));

        cluster.isolateNode(oldLeader);
        await("old leader to step down", () -> cluster.getNode(oldLeader).status() != NodeStatus.LEADER);
        String newLeader = awaitStableLeader(Set.of(oldLeader));
        assertNotEquals(oldLeader, newLeader);
        cluster.submit(set("during-partition", "2"));
        assertNull(cluster.getNode(oldLeader).state().get("during-partition"));

        cluster.healNode(oldLeader);
        awaitStableLeader();
        awaitAllRunningNodesHave(Map.of("before", "1", "during-partition", "2"));
    }

    @Test
    void addingNodeWithoutQuorumFailsCleanly() {
        List<String> ids = addNodes(3);
        awaitStableLeader();
        cluster.suspendNode(ids.get(0));
        cluster.suspendNode(ids.get(1));
        await("no leader", () -> cluster.getLeader().isEmpty());

        ClusterException e = assertThrows(ClusterException.class, cluster::addNode);
        assertEquals(ClusterException.Reason.UNAVAILABLE, e.reason());
        // Nothing reached a leader's log, so the half-added node must be gone again.
        assertEquals(List.of(ids.get(2)), cluster.getAllLiveNodes());
    }

    @Test
    void survivesRepeatedLeaderCrashes() {
        List<String> ids = addNodes(5);
        for (int round = 0; round < 6; round++) {
            String leader = awaitStableLeader();
            cluster.submit(set("round", String.valueOf(round)));
            cluster.suspendNode(leader);
            awaitStableLeader();
            cluster.resumeNode(leader);
        }
        awaitStableLeader();
        cluster.submit(set("done", "yes"));
        awaitAllRunningNodesHave(Map.of("round", "5", "done", "yes"));
        assertEquals(ids, cluster.getAllLiveNodes());
    }

    // ------------------------------------------------------------------ helpers

    private List<String> addNodes(int count) {
        List<String> ids = new java.util.ArrayList<>();
        for (int i = 0; i < count; i++) {
            ids.add(cluster.addNode());
        }
        return ids;
    }

    private static Command set(String key, String value) {
        return new Command(Command.Op.SET, key, value);
    }

    private String awaitStableLeader() {
        return awaitStableLeader(Set.of());
    }

    /** One leader that every other running node follows, ignoring nodes cut off from the network. */
    private String awaitStableLeader(Set<String> isolated) {
        AtomicReference<String> found = new AtomicReference<>();
        await("a single leader followed by all running nodes", () -> {
            List<NodeView> up = cluster.getNodes().stream()
                    .filter(v -> v.status() != NodeStatus.STOPPED && !isolated.contains(v.id()))
                    .toList();
            List<NodeView> leaders = up.stream().filter(v -> v.status() == NodeStatus.LEADER).toList();
            if (leaders.size() != 1) {
                return false;
            }
            NodeView leader = leaders.get(0);
            boolean allFollow = up.stream().allMatch(v -> leader.id().equals(v.leaderId()) && v.term() == leader.term());
            found.set(leader.id());
            return allFollow;
        });
        return found.get();
    }

    private void awaitAllRunningNodesHave(Map<String, String> expected) {
        await("state " + expected + " on every running node", () -> cluster.getNodes().stream()
                .filter(v -> v.status() != NodeStatus.STOPPED)
                .allMatch(v -> v.state().equals(expected)));
    }

    private static void await(String what, BooleanSupplier condition) {
        long deadline = System.currentTimeMillis() + WAIT_MS;
        while (System.currentTimeMillis() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            try {
                Thread.sleep(10);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError(e);
            }
        }
        throw new AssertionError("Timed out waiting for " + what);
    }

    /** Samples every node continuously and fails the test if two nodes ever lead the same term. */
    private final class ElectionSafetyMonitor {
        private final Map<Long, String> leaderByTerm = new ConcurrentHashMap<>();
        private final AtomicReference<String> violation = new AtomicReference<>();
        private final AtomicBoolean running = new AtomicBoolean();
        private Thread thread;

        void start() {
            running.set(true);
            thread = new Thread(() -> {
                while (running.get()) {
                    for (NodeView v : cluster.getNodes()) {
                        if (v.status() == NodeStatus.LEADER) {
                            String previous = leaderByTerm.putIfAbsent(v.term(), v.id());
                            if (previous != null && !previous.equals(v.id())) {
                                violation.compareAndSet(null, "term " + v.term() + " led by " + previous + " and " + v.id());
                            }
                        }
                    }
                    LockSupport.parkNanos(200_000);
                }
            }, "election-safety-monitor");
            thread.setDaemon(true);
            thread.start();
        }

        void stop() {
            running.set(false);
            try {
                thread.join();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }
}
