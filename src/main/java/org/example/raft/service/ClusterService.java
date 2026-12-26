package org.example.raft.service;

import jakarta.annotation.PreDestroy;
import org.example.raft.enums.NodeStatus;
import org.example.raft.nodes.Node;
import org.example.raft.protocol.RaftException;
import org.example.raft.protocol.RaftException.Reason;
import org.example.raft.protocol.RaftProtocol.ClientCommand;
import org.example.raft.protocol.RaftProtocol.Membership;
import org.example.raft.protocol.RaftProtocol.Message;
import org.example.raft.protocol.RaftProtocol.NodeView;
import org.example.raft.protocol.RaftProtocol.Receipt;
import org.example.raft.service.ClusterTelemetry.Health;
import org.example.raft.service.ClusterTelemetry.NodeHealth;
import org.example.raft.service.ClusterTelemetry.Quorum;
import org.example.raft.service.ClusterTelemetry.Snapshot;
import org.example.raft.service.ClusterTelemetry.Traffic;
import org.example.raft.storage.FileRaftStore;
import org.example.raft.storage.RaftStore.PersistentState;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.OverlappingFileLockException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static java.nio.file.StandardCopyOption.ATOMIC_MOVE;
import static java.nio.file.StandardOpenOption.CREATE;
import static java.nio.file.StandardOpenOption.READ;
import static java.nio.file.StandardOpenOption.WRITE;

@Service
public class ClusterService implements AutoCloseable {
    private static final int MAX_VOTERS = 32;
    private static final int MAX_REQUEST_ID_LENGTH = 128;
    private static final int MAX_PAYLOAD_BYTES = 4_096;
    private static final Comparator<String> NODE_ORDER = Comparator.comparingLong(Long::parseLong);
    private static final Set<Path> OPEN_DATA_DIRECTORIES = ConcurrentHashMap.newKeySet();

    private final Path dataDir;
    private final int initialVoters;
    private final long operationTimeoutMillis;
    private final ConcurrentMap<String, NodeSlot> nodes = new ConcurrentHashMap<>();
    private final ClusterTelemetry telemetry = new ClusterTelemetry();

    private volatile Membership initialMembership;
    private volatile boolean started;
    private boolean closed;
    private Path lockedPath;
    private FileChannel lockChannel;
    private FileLock directoryLock;

    public ClusterService(@Value("${raft.data-dir:./raft-data}") Path dataDir,
                          @Value("${raft.initial-voters:3}") int initialVoters,
                          @Value("${raft.operation-timeout-ms:3000}") long operationTimeoutMillis) {
        if (initialVoters < 1 || initialVoters > MAX_VOTERS || operationTimeoutMillis < 1) {
            throw new IllegalArgumentException("Invalid initial voter count or operation timeout");
        }
        this.dataDir = dataDir.toAbsolutePath().normalize();
        this.initialVoters = initialVoters;
        this.operationTimeoutMillis = operationTimeoutMillis;
    }

    public synchronized void start() {
        if (closed) {
            throw new RaftException(Reason.UNAVAILABLE, "Cluster is closed");
        }
        if (started) {
            return;
        }
        try {
            createDirectory(dataDir);
            lockDirectory();
            bootstrap();
            forceDirectory(dataDir);
            initialMembership = loadInitialMembership();
            try (var directories = Files.list(nodeDirectory())) {
                for (Path directory : directories.filter(Files::isDirectory).toList()) {
                    String id = directory.getFileName().toString();
                    if (id.matches("[1-9][0-9]*")) {
                        Long.parseLong(id);
                        loadNode(id, directory);
                    }
                }
            }
            Membership recovered = committedMembership();
            if (!nodes.keySet().containsAll(initialMembership.voters())
                    || !nodes.keySet().containsAll(recovered.voters())) {
                throw new IOException("A voter is missing its storage directory");
            }
            started = true;
            for (NodeSlot slot : nodes.values()) {
                if (!slot.suspended && (recovered.voters().contains(slot.id) || slot.joining)) {
                    startWorker(slot);
                }
            }
        } catch (IOException | RuntimeException failure) {
            started = false;
            try {
                stopWorkers();
            } catch (RuntimeException cleanupFailure) {
                failure.addSuppressed(cleanupFailure);
            } finally {
                nodes.clear();
                try {
                    unlockDirectory();
                } catch (RuntimeException cleanupFailure) {
                    failure.addSuppressed(cleanupFailure);
                }
            }
            if (failure instanceof RaftException raftException) {
                throw raftException;
            }
            throw new RaftException(Reason.UNAVAILABLE, "Could not start cluster: " + failure.getMessage(), failure);
        }
    }

    public boolean isClusterUp() {
        return leaderWithQuorum().isPresent();
    }

    public String getPrimaryNode() {
        return requireLeader().view().id();
    }

    public NodeView getNode(String id) {
        return requireNode(id).view();
    }

    public List<String> getAllLiveNodes() {
        if (!started) {
            return List.of();
        }
        Set<String> voters = committedMembership().voters();
        return voters.stream().filter(this::isLive).sorted(NODE_ORDER).toList();
    }

    public Snapshot getTelemetry(String epoch, long after) {
        if (after < 0) {
            throw new RaftException(Reason.INVALID_REQUEST, "Traffic cursor cannot be negative");
        }
        return new Snapshot(getHealth(), readTraffic(epoch, after));
    }

    Traffic readTraffic(String epoch, long after) {
        return telemetry.read(epoch, after);
    }

    void awaitTraffic(String epoch, long after, long waitMillis) throws InterruptedException {
        telemetry.awaitTraffic(epoch, after, waitMillis);
    }

    Health getHealth() {
        if (!started) {
            return new Health(false, null, new Quorum(0, 0, 0), null, List.of());
        }

        Membership committed = committedMembership();
        Set<String> committedVoters = committed.voters();
        Optional<NodeView> leader = leaderWithQuorum().map(Node::view);
        Membership voting = leader.or(() -> leaderWorkers().map(Node::view)
                        .max(Comparator.comparingLong(NodeView::term)))
                .map(NodeView::membership)
                .orElse(committed);
        List<NodeHealth> health = nodes.values().stream()
                .filter(slot -> committedVoters.contains(slot.id) || slot.joining)
                .sorted(Comparator.comparing(slot -> slot.id, NODE_ORDER))
                .map(slot -> {
                    NodeView view = slot.view();
                    return new NodeHealth(view.id(), view.status(), view.term(), view.commitIndex(),
                            !slot.suspended && isOnline(view.status()), slot.joining && !committedVoters.contains(slot.id));
                })
                .toList();
        return new Health(true, leader.map(NodeView::id).orElse(null), quorum(voting.oldVoters()),
                voting.joint() ? quorum(voting.newVoters()) : null, health);
    }

    public synchronized String addNode() {
        requireStarted();
        Optional<NodeSlot> pending = nodes.values().stream().filter(slot -> slot.joining).findFirst();
        if (pending.isPresent() && isCommittedVoter(pending.get().id)) {
            finishJoin(pending.get());
            return pending.get().id;
        }

        Node leader = requireLeader();
        Membership membership = leader.view().membership();
        if (pending.isEmpty() && membership.joint()) {
            throw new RaftException(Reason.CONFLICT, "A membership change is in progress");
        }
        if (pending.isEmpty() && membership.voters().size() >= MAX_VOTERS) {
            throw new RaftException(Reason.CONFLICT, "Cluster has reached its voter limit of " + MAX_VOTERS);
        }

        NodeSlot slot = pending.orElseGet(this::registerJoiner);
        if (slot.suspended) {
            throw new RaftException(Reason.CONFLICT, "Activate joining node " + slot.id + " before retrying");
        }
        if (!isLive(slot.id)) {
            startWorker(slot);
        }
        Set<String> proposed = new HashSet<>(membership.joint() ? membership.newVoters() : membership.voters());
        if (membership.joint() && !proposed.contains(slot.id)) {
            throw new RaftException(Reason.CONFLICT, "A different membership change is in progress");
        }
        proposed.add(slot.id);
        await(leader.reconfigure(Set.copyOf(proposed)), "Adding node " + slot.id);
        finishJoin(slot);
        return slot.id;
    }

    public synchronized void suspendNode(String id) {
        requireStarted();
        NodeSlot slot = requireNode(id);
        setSuspended(slot, true);
        stopWorker(slot);
    }

    public synchronized void activateNode(String id) {
        requireStarted();
        NodeSlot slot = requireNode(id);
        if (!committedMembership().voters().contains(id) && !slot.joining) {
            throw new RaftException(Reason.CONFLICT, "Node " + id + " has been removed");
        }
        if (!isLive(id)) {
            setSuspended(slot, false);
            startWorker(slot);
        }
    }

    public synchronized void removeNode(String id) {
        requireStarted();
        NodeSlot slot = requireNode(id);
        Membership committed = committedMembership();
        if (slot.joining) {
            if (!isCommittedVoter(id)) {
                throw new RaftException(Reason.CONFLICT, "Node " + id + " is still joining the cluster");
            }
            finishJoin(slot);
        }
        if (committed.voters().contains(id)) {
            Node leader = requireLeader();
            Membership membership = leader.view().membership();
            if (membership.joint() && (!membership.oldVoters().contains(id) || membership.newVoters().contains(id))) {
                throw new RaftException(Reason.CONFLICT, "A different membership change is in progress");
            }
            Set<String> proposed = new HashSet<>(membership.joint() ? membership.newVoters() : membership.voters());
            proposed.remove(id);
            if (proposed.isEmpty()) {
                throw new RaftException(Reason.INVALID_REQUEST, "The cluster must keep at least one voter");
            }
            await(leader.reconfigure(Set.copyOf(proposed)), "Removing node " + id);
        }
        setSuspended(slot, true);
        stopWorker(slot);
    }

    public Receipt submit(ClientCommand command) {
        if (command == null || command.requestId() == null || command.requestId().isBlank()
                || command.requestId().length() > MAX_REQUEST_ID_LENGTH
                || command.payload() == null || command.payload().isBlank()
                || command.payload().getBytes(StandardCharsets.UTF_8).length > MAX_PAYLOAD_BYTES) {
            throw new RaftException(Reason.INVALID_REQUEST, "Supply a request ID and a payload of up to 4096 UTF-8 bytes");
        }
        return await(requireLeader().submit(command), "Command " + command.requestId());
    }

    @Override
    @PreDestroy
    public synchronized void close() {
        if (closed) {
            return;
        }
        closed = true;
        started = false;
        try {
            stopWorkers();
        } finally {
            unlockDirectory();
        }
    }

    private void lockDirectory() throws IOException {
        Path canonical = dataDir.toRealPath();
        if (!OPEN_DATA_DIRECTORIES.add(canonical)) {
            throw new RaftException(Reason.CONFLICT, "Cluster data directory is in use");
        }
        lockedPath = canonical;
        lockChannel = FileChannel.open(dataDir.resolve("cluster.lock"), CREATE, WRITE);
        try {
            directoryLock = lockChannel.tryLock();
        } catch (OverlappingFileLockException failure) {
            throw new RaftException(Reason.CONFLICT, "Cluster data directory is in use", failure);
        }
        if (directoryLock == null) {
            throw new RaftException(Reason.CONFLICT, "Cluster data directory is in use");
        }
    }

    private void unlockDirectory() {
        try {
            if (lockChannel != null) {
                lockChannel.close();
            }
        } catch (IOException failure) {
            throw new UncheckedIOException("Could not close cluster data directory lock", failure);
        } finally {
            directoryLock = null;
            lockChannel = null;
            if (lockedPath != null) {
                OPEN_DATA_DIRECTORIES.remove(lockedPath);
                lockedPath = null;
            }
        }
    }

    private void bootstrap() throws IOException {
        if (Files.exists(stateDirectory())) {
            return;
        }
        List<String> ids = IntStream.rangeClosed(1, initialVoters).mapToObj(Integer::toString).toList();
        Path staging = Files.createTempDirectory(dataDir, ".bootstrap-");
        try {
            Path manifest = staging.resolve("initial-voters");
            Files.write(manifest, ids);
            try (FileChannel channel = FileChannel.open(manifest, WRITE)) {
                channel.force(true);
            }
            for (String id : ids) {
                new FileRaftStore(staging.resolve("nodes").resolve(id)).save(PersistentState.empty());
            }
            forceDirectory(staging);
            Files.move(staging, stateDirectory(), ATOMIC_MOVE);
        } finally {
            removeStagingDirectory(staging);
        }
    }

    private Membership loadInitialMembership() throws IOException {
        List<String> ids = Files.readAllLines(stateDirectory().resolve("initial-voters"));
        Set<String> voters = Set.copyOf(ids);
        if (ids.isEmpty() || ids.size() > MAX_VOTERS || voters.size() != ids.size()
                || ids.stream().anyMatch(id -> !id.matches("[1-9][0-9]*"))) {
            throw new IOException("Invalid initial voter manifest");
        }
        return Membership.stable(voters);
    }

    private Path stateDirectory() {
        return dataDir.resolve("cluster");
    }

    private Path nodeDirectory() {
        return stateDirectory().resolve("nodes");
    }

    private void loadNode(String id, Path directory) {
        NodeSlot slot = new NodeSlot(id, directory);
        slot.stoppedView = stoppedView(newWorker(slot).view());
        nodes.put(id, slot);
    }

    private NodeSlot registerJoiner() {
        long lastId = nodes.keySet().stream().mapToLong(Long::parseLong).max().orElseThrow();
        long nextId = Math.incrementExact(lastId);
        String id = Long.toString(nextId);
        Path directory = nodeDirectory().resolve(id);
        try {
            if (Files.notExists(directory)) {
                Path staging = Files.createTempDirectory(nodeDirectory(), ".joining-");
                try {
                    new FileRaftStore(staging).save(PersistentState.empty());
                    Files.createFile(staging.resolve("joining"));
                    forceDirectory(staging);
                    Files.move(staging, directory, ATOMIC_MOVE);
                } finally {
                    removeStagingDirectory(staging);
                }
            }
            forceDirectory(nodeDirectory());
            loadNode(id, directory);
        } catch (IOException | IllegalStateException failure) {
            throw new RaftException(Reason.UNAVAILABLE, "Could not register a joining node", failure);
        }
        return requireNode(id);
    }

    private void finishJoin(NodeSlot slot) {
        try {
            Files.deleteIfExists(slot.directory.resolve("joining"));
            forceDirectory(slot.directory);
            slot.joining = false;
        } catch (IOException failure) {
            throw new RaftException(Reason.UNAVAILABLE, "Node joined but its registration could not be finalized", failure);
        }
    }

    private void setSuspended(NodeSlot slot, boolean suspended) {
        Path marker = slot.directory.resolve("suspended");
        try {
            if (suspended && Files.notExists(marker)) {
                Files.createFile(marker);
            } else if (!suspended) {
                Files.deleteIfExists(marker);
            }
            forceDirectory(slot.directory);
            slot.suspended = suspended;
        } catch (IOException failure) {
            throw new RaftException(Reason.UNAVAILABLE, "Could not update node " + slot.id + " lifecycle", failure);
        }
    }

    private Node newWorker(NodeSlot slot) {
        return new Node(slot.id, initialMembership, slot.store,
                (recipient, message) -> send(slot.id, recipient, message));
    }

    private void startWorker(NodeSlot slot) {
        stopWorker(slot);
        try {
            Node node = newWorker(slot);
            slot.worker = node;
            node.start();
        } catch (RuntimeException failure) {
            stopWorker(slot);
            throw new RaftException(Reason.UNAVAILABLE, "Could not start node " + slot.id, failure);
        }
    }

    private static void stopWorker(NodeSlot slot) {
        Node node = slot.worker;
        if (node != null) {
            node.close();
            slot.stoppedView = stoppedView(node.view());
            slot.worker = null;
        }
    }

    private void stopWorkers() {
        for (NodeSlot slot : nodes.values()) {
            stopWorker(slot);
        }
    }

    private void send(String sender, String recipient, Message message) {
        NodeSlot slot = nodes.get(recipient);
        Node destination = slot == null ? null : slot.worker;
        boolean delivered = started && destination != null && !slot.suspended && destination.receive(sender, message);
        telemetry.record(sender, recipient, message, delivered);
    }

    private Quorum quorum(Set<String> voters) {
        int online = (int) voters.stream().filter(this::isLive).count();
        return new Quorum(online, voters.size(), voters.size() / 2 + 1);
    }

    private boolean isLive(String id) {
        NodeSlot slot = nodes.get(id);
        Node worker = slot == null ? null : slot.worker;
        if (worker == null || slot.suspended) {
            return false;
        }
        return isOnline(worker.view().status());
    }

    private static boolean isOnline(NodeStatus status) {
        return switch (status) {
            case FOLLOWER, CANDIDATE, LEADER -> true;
            case STARTING, STOPPED, FAILED -> false;
        };
    }

    private Optional<Node> leaderWithQuorum() {
        return leaderWorkers()
                .filter(node -> node.view().membership().hasQuorum(this::isLive))
                .max(Comparator.comparingLong(node -> node.view().term()));
    }

    private Stream<Node> leaderWorkers() {
        if (!started) {
            return Stream.empty();
        }
        return nodes.values().stream()
                .filter(slot -> !slot.suspended)
                .map(slot -> slot.worker)
                .filter(node -> node != null && node.view().status() == NodeStatus.LEADER);
    }

    private Membership committedMembership() {
        return nodes.values().stream()
                .map(NodeSlot::view)
                .max(Comparator.comparingLong(NodeView::commitIndex))
                .map(NodeView::committedMembership)
                .orElse(initialMembership);
    }

    private boolean isCommittedVoter(String id) {
        Membership membership = committedMembership();
        return !membership.joint() && membership.voters().contains(id);
    }

    private Node requireLeader() {
        requireStarted();
        return leaderWithQuorum().orElseThrow(
                () -> new RaftException(Reason.UNAVAILABLE, "No leader with a live voter quorum"));
    }

    private NodeSlot requireNode(String id) {
        NodeSlot slot = nodes.get(id);
        if (slot == null) {
            throw new RaftException(Reason.NOT_FOUND, "Unknown node " + id);
        }
        return slot;
    }

    private void requireStarted() {
        if (!started) {
            throw new RaftException(Reason.UNAVAILABLE, "Start the cluster first");
        }
    }

    private <T> T await(CompletableFuture<T> result, String action) {
        try {
            return result.get(operationTimeoutMillis, TimeUnit.MILLISECONDS);
        } catch (TimeoutException failure) {
            result.cancel(false);
            throw new RaftException(Reason.UNAVAILABLE, action + " timed out; it may still commit", failure);
        } catch (InterruptedException failure) {
            result.cancel(false);
            Thread.currentThread().interrupt();
            throw new RaftException(Reason.UNAVAILABLE, action + " was interrupted", failure);
        } catch (ExecutionException failure) {
            if (failure.getCause() instanceof RaftException raftException) {
                throw raftException;
            }
            throw new RaftException(Reason.UNAVAILABLE, action + " failed", failure.getCause());
        }
    }

    private static NodeView stoppedView(NodeView view) {
        return new NodeView(view.id(), NodeStatus.STOPPED, view.term(), null, view.commitIndex(),
                view.membership(), view.committedMembership());
    }

    private static void createDirectory(Path directory) throws IOException {
        if (Files.isDirectory(directory)) {
            return;
        }
        Path parent = directory.getParent();
        if (parent == null) {
            throw new IOException("Data directory root does not exist: " + directory);
        }
        createDirectory(parent);
        Files.createDirectories(directory);
        forceDirectory(parent);
    }

    private static void forceDirectory(Path directory) throws IOException {
        try (FileChannel channel = FileChannel.open(directory, READ)) {
            channel.force(true);
        }
    }

    private static void removeStagingDirectory(Path staging) throws IOException {
        if (Files.exists(staging)) {
            try (var paths = Files.walk(staging)) {
                for (Path path : paths.sorted(Comparator.reverseOrder()).toList()) {
                    Files.deleteIfExists(path);
                }
            }
        }
    }

    private static final class NodeSlot {
        final String id;
        final Path directory;
        final FileRaftStore store;
        volatile boolean suspended;
        volatile boolean joining;
        volatile NodeView stoppedView;
        volatile Node worker;

        NodeSlot(String id, Path directory) {
            this.id = id;
            this.directory = directory;
            store = new FileRaftStore(directory, true);
            suspended = Files.exists(directory.resolve("suspended"));
            joining = Files.exists(directory.resolve("joining"));
        }

        NodeView view() {
            Node node = worker;
            return node == null ? stoppedView : node.view();
        }
    }
}
