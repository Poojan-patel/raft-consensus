package org.example.raft.service;

import org.example.raft.enums.NodeStatus;
import org.example.raft.nodes.InMemoryNetwork;
import org.example.raft.nodes.Node;
import org.example.raft.nodes.NodeView;
import org.example.raft.nodes.RaftTiming;
import org.example.raft.protocol.Command;
import org.example.raft.protocol.ProposalRejectedException;
import org.example.raft.protocol.Receipt;
import org.example.raft.service.ClusterException.Reason;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

/**
 * Hosts the simulated cluster: creates nodes, wires them to the in-memory network, and acts as the
 * client that finds the leader and submits proposals. It holds no Raft state of its own; nodes only
 * learn about each other through messages.
 */
@Service
public class ClusterService implements AutoCloseable {
    private static final Logger log = LoggerFactory.getLogger(ClusterService.class);
    private static final Comparator<String> BY_ID = Comparator.comparingInt(String::length)
            .thenComparing(Comparator.naturalOrder());

    private final RaftTiming timing;
    private final long clientTimeoutMillis;
    private final InMemoryNetwork network = new InMemoryNetwork();
    private final Map<String, Node> nodes = new ConcurrentHashMap<>();
    private final AtomicInteger nextId = new AtomicInteger(1);
    private final AtomicBoolean clusterUp = new AtomicBoolean();
    private final Object membershipLock = new Object();
    private volatile String leaderHint;

    public ClusterService(@Value("${raft.heartbeat-ms:50}") long heartbeatMillis,
                          @Value("${raft.election-timeout-min-ms:150}") long electionTimeoutMinMillis,
                          @Value("${raft.election-timeout-max-ms:300}") long electionTimeoutMaxMillis,
                          @Value("${raft.client-timeout-ms:3000}") long clientTimeoutMillis) {
        this.timing = new RaftTiming(heartbeatMillis, electionTimeoutMinMillis, electionTimeoutMaxMillis);
        this.clientTimeoutMillis = clientTimeoutMillis;
    }

    public void start() {
        if (clusterUp.compareAndSet(false, true)) {
            log.info("Cluster started with timing {}", timing);
        }
    }

    public boolean isClusterUp() {
        return clusterUp.get();
    }

    /**
     * The first node bootstraps a one-member cluster and elects itself. Every later node starts empty
     * and is added through a membership change committed by the current leader, so the majority is
     * always counted against a configuration every member agrees on.
     */
    public String addNode() {
        requireUp();
        synchronized (membershipLock) {
            String id = String.valueOf(nextId.getAndIncrement());
            boolean bootstrap = nodes.isEmpty();
            Node node = new Node(id, bootstrap ? Set.of(id) : Set.of(), network, timing);
            nodes.put(id, node);
            network.register(node);
            node.start();
            if (bootstrap) {
                log.info("Bootstrapped cluster with node {}", id);
                return id;
            }
            try {
                propose("adding node " + id, leader -> leader.proposeAddMember(id));
            } catch (ClusterException e) {
                if (e.reason() != Reason.OUTCOME_UNKNOWN) {
                    // Never reached a leader's log, so it is safe to forget the node entirely.
                    node.stop();
                    network.unregister(id);
                    nodes.remove(id);
                }
                throw e;
            }
            log.info("Node {} joined the cluster", id);
            return id;
        }
    }

    public Receipt submit(Command command) {
        requireUp();
        if (command == null || command.op() == null || command.key() == null || command.key().isBlank()) {
            throw new ClusterException(Reason.BAD_REQUEST, "command needs an op (SET or DELETE) and a key");
        }
        if (command.op() == Command.Op.SET && command.value() == null) {
            throw new ClusterException(Reason.BAD_REQUEST, "SET needs a value");
        }
        return propose(command.op() + " " + command.key(), node -> node.propose(command));
    }

    public List<String> getAllLiveNodes() {
        return nodes.values().stream().filter(Node::isRunning).map(Node::id).sorted(BY_ID).toList();
    }

    public List<NodeView> getNodes() {
        return nodes.values().stream().map(Node::view).sorted(Comparator.comparing(NodeView::id, BY_ID)).toList();
    }

    public NodeView getNode(String id) {
        return find(id).view();
    }

    /** The leader of the newest term, as far as the nodes themselves report it. */
    public Optional<String> getLeader() {
        return nodes.values().stream()
                .map(Node::view)
                .filter(v -> v.status() == NodeStatus.LEADER)
                .max(Comparator.comparingLong(NodeView::term))
                .map(NodeView::id);
    }

    /** Crash a node. It keeps its term, vote and log, and can be brought back with {@link #resumeNode}. */
    public void suspendNode(String id) {
        find(id).stop();
        log.info("Node {} suspended", id);
    }

    public void resumeNode(String id) {
        requireUp();
        find(id).start();
        log.info("Node {} resumed", id);
    }

    /** Cut every network link to and from a node, while its thread keeps running. */
    public void isolateNode(String id) {
        find(id);
        network.isolate(id);
        log.info("Node {} isolated from the network", id);
    }

    public void healNode(String id) {
        find(id);
        network.heal(id);
        log.info("Node {} reconnected to the network", id);
    }

    @Override
    public void close() {
        nodes.values().forEach(Node::stop);
    }

    /**
     * Client side of Raft: try the last known leader, follow redirects, and retry until a leader commits
     * the proposal or the client timeout runs out. Only used for idempotent proposals, so retrying one
     * whose outcome is unknown is safe.
     */
    private Receipt propose(String what, Function<Node, CompletableFuture<Receipt>> request) {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(clientTimeoutMillis);
        String target = leaderHint;
        boolean mayHaveBeenAppended = false;
        while (true) {
            long remaining = deadline - System.nanoTime();
            if (remaining <= 0) {
                if (mayHaveBeenAppended) {
                    throw new ClusterException(Reason.OUTCOME_UNKNOWN,
                            what + " was appended by a leader that then lost leadership; it may still commit");
                }
                throw new ClusterException(Reason.UNAVAILABLE,
                        "No leader could take " + what + " within " + clientTimeoutMillis + " ms");
            }
            Node node = pickNode(target);
            if (node == null) {
                pause();
                target = null;
                continue;
            }
            try {
                Receipt receipt = request.apply(node).get(remaining, TimeUnit.NANOSECONDS);
                leaderHint = receipt.leaderId();
                return receipt;
            } catch (TimeoutException e) {
                throw new ClusterException(Reason.OUTCOME_UNKNOWN, what + " was accepted by node " + node.id()
                        + " but not committed within " + clientTimeoutMillis + " ms; it may still commit");
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new ClusterException(Reason.UNAVAILABLE, "Interrupted while waiting for " + what);
            } catch (ExecutionException e) {
                if (!(e.getCause() instanceof ProposalRejectedException rejected)) {
                    throw new IllegalStateException(e.getCause());
                }
                switch (rejected.reason()) {
                    case NOT_LEADER -> {
                        target = rejected.leaderHint();
                        if (target == null || target.equals(node.id())) {
                            target = null;
                            pause(); // election in progress
                        }
                    }
                    case RETRY_LATER, NODE_STOPPED -> {
                        target = null;
                        pause();
                    }
                    case LEADERSHIP_LOST -> {
                        mayHaveBeenAppended = true;
                        target = null;
                        pause();
                    }
                }
            }
        }
    }

    private Node pickNode(String preferred) {
        if (preferred != null) {
            Node node = nodes.get(preferred);
            if (node != null && node.isRunning()) {
                return node;
            }
        }
        List<Node> running = nodes.values().stream().filter(Node::isRunning).toList();
        return running.isEmpty() ? null : running.get(ThreadLocalRandom.current().nextInt(running.size()));
    }

    private void pause() {
        try {
            Thread.sleep(timing.heartbeatMillis());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new ClusterException(Reason.UNAVAILABLE, "Interrupted");
        }
    }

    private Node find(String id) {
        Node node = nodes.get(id);
        if (node == null) {
            throw new ClusterException(Reason.NOT_FOUND, "Node " + id + " does not exist");
        }
        return node;
    }

    private void requireUp() {
        if (!clusterUp.get()) {
            throw new ClusterException(Reason.NOT_STARTED, "Cluster is not started; POST /cluster first");
        }
    }
}
