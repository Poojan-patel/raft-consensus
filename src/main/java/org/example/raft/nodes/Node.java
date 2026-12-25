package org.example.raft.nodes;

import org.example.raft.enums.NodeStatus;
import org.example.raft.protocol.Command;
import org.example.raft.protocol.LogEntry;
import org.example.raft.protocol.ProposalRejectedException;
import org.example.raft.protocol.ProposalRejectedException.Reason;
import org.example.raft.protocol.Receipt;
import org.example.raft.protocol.Rpc.AppendEntries;
import org.example.raft.protocol.Rpc.AppendReply;
import org.example.raft.protocol.Rpc.Message;
import org.example.raft.protocol.Rpc.RequestVote;
import org.example.raft.protocol.Rpc.VoteReply;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

/**
 * One Raft server.
 *
 * <p>Each node owns one worker thread and one inbox. Peers never call into a node directly: they drop
 * messages into its inbox through the {@link Transport}, and the node's own thread handles them one at a
 * time. All Raft state below is touched only by that thread, so it needs no locks.
 *
 * <p>Implements leader election, log replication and commitment from the Raft paper (Figure 2), plus
 * single-server membership changes, a no-op on election, and leader step-down when it loses contact
 * with a majority (CheckQuorum).
 */
public final class Node {
    private static final Logger log = LoggerFactory.getLogger(Node.class);
    private static final int INBOX_CAPACITY = 10_000;
    private static final int MAX_ENTRIES_PER_APPEND = 64;
    private static final Comparator<String> BY_ID = Comparator.comparingInt(String::length)
            .thenComparing(Comparator.naturalOrder());

    private final String id;
    private final Transport transport;
    private final RaftTiming timing;
    private final BlockingQueue<Object> inbox = new LinkedBlockingQueue<>(INBOX_CAPACITY);
    private final Object lifecycle = new Object();

    // Persistent state (Figure 2). Survives stop()/start(), as if it had been written to disk.
    private long currentTerm;
    private String votedFor;
    private final List<LogEntry> entries = new ArrayList<>(); // entries.get(i) holds log index i + 1

    // Volatile state. Lost on stop() and rebuilt from the log and the leader after start().
    private NodeStatus status = NodeStatus.STOPPED;
    private String leaderId;
    private long commitIndex;
    private long lastApplied;
    private Set<String> members = Set.of();
    private final Map<String, String> stateMachine = new HashMap<>();
    private Map<String, String> stateSnapshot = Map.of();
    private final Set<String> votes = new HashSet<>();
    private long electionDeadline;

    // Leader-only volatile state.
    private final Map<String, Long> nextIndex = new HashMap<>();
    private final Map<String, Long> matchIndex = new HashMap<>();
    private final Map<String, Long> lastHeardFrom = new HashMap<>();
    private final Map<Long, Pending> pending = new HashMap<>();
    private long termStartIndex;
    private long heartbeatDeadline;

    private volatile boolean running;
    private volatile NodeView view;
    private Thread worker; // guarded by lifecycle

    private record Proposal(Command command, String newMember, CompletableFuture<Receipt> reply) {
    }

    private record Pending(long term, CompletableFuture<Receipt> reply) {
    }

    /**
     * @param bootstrapMembers the initial configuration, for the very first node of a new cluster only.
     *                         Every other node starts with an empty log and learns the configuration
     *                         from the leader; until then it never starts an election.
     */
    public Node(String id, Set<String> bootstrapMembers, Transport transport, RaftTiming timing) {
        this.id = Objects.requireNonNull(id);
        this.transport = Objects.requireNonNull(transport);
        this.timing = Objects.requireNonNull(timing);
        if (!bootstrapMembers.isEmpty()) {
            entries.add(LogEntry.config(0, bootstrapMembers));
        }
        members = latestConfig();
        publishView();
    }

    // ------------------------------------------------------------------ lifecycle (any thread)

    public String id() {
        return id;
    }

    public boolean isRunning() {
        return running;
    }

    public NodeView view() {
        return view;
    }

    /** Starts the node, or restarts it after {@link #stop()} with only its persistent state intact. */
    public void start() {
        synchronized (lifecycle) {
            if (running) {
                return;
            }
            if (worker != null) {
                joinQuietly(worker); // a crashed worker may still be in its finally block
            }
            rejectQueuedProposals();
            inbox.clear();
            status = NodeStatus.FOLLOWER;
            leaderId = null;
            commitIndex = 0;
            lastApplied = 0;
            stateMachine.clear();
            stateSnapshot = Map.of();
            votes.clear();
            clearLeaderState();
            members = latestConfig();
            resetElectionTimer();
            running = true;
            publishView();
            worker = new Thread(this::run, "raft-node-" + id);
            worker.setDaemon(true);
            worker.start();
        }
    }

    /** Simulates a crash: the thread stops, in-flight messages are lost, persistent state is kept. */
    public void stop() {
        synchronized (lifecycle) {
            if (!running) {
                return;
            }
            running = false;
            worker.interrupt();
            joinQuietly(worker);
        }
    }

    /** Called by the transport on the sender's thread; only enqueues. */
    void deliver(Message message) {
        if (running) {
            inbox.offer(message); // a full inbox drops the message, like a congested network
        }
    }

    public CompletableFuture<Receipt> propose(Command command) {
        if (command == null || command.op() == null || command.key() == null
                || (command.op() == Command.Op.SET && command.value() == null)) {
            throw new IllegalArgumentException("command needs an op, a key, and a value for SET");
        }
        return enqueue(new Proposal(command, null, new CompletableFuture<>()));
    }

    public CompletableFuture<Receipt> proposeAddMember(String nodeId) {
        return enqueue(new Proposal(null, Objects.requireNonNull(nodeId), new CompletableFuture<>()));
    }

    private CompletableFuture<Receipt> enqueue(Proposal proposal) {
        if (!running || !inbox.offer(proposal)) {
            proposal.reply().completeExceptionally(
                    new ProposalRejectedException(Reason.NODE_STOPPED, null, "node " + id + " is not running"));
        }
        return proposal.reply();
    }

    // ------------------------------------------------------------------ event loop (worker thread only)

    private void run() {
        log.info("Node {} up: term={}, log={} entries, members={}", id, currentTerm, entries.size(), sorted(members));
        try {
            while (running) {
                long deadline = status == NodeStatus.LEADER ? heartbeatDeadline : electionDeadline;
                Object event = inbox.poll(Math.max(0, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
                if (event != null) {
                    handle(event);
                }
                onTimer(System.nanoTime());
                publishView();
            }
        } catch (InterruptedException e) {
            // stop() interrupts us; fall through to shut down
        } catch (RuntimeException e) {
            log.error("Node {} crashed", id, e);
        } finally {
            failPending("node " + id + " stopped while the proposal was in flight; it may or may not commit");
            rejectQueuedProposals();
            clearLeaderState();
            status = NodeStatus.STOPPED;
            leaderId = null;
            publishView();
            running = false;
            log.info("Node {} down (term {})", id, currentTerm);
        }
    }

    private void handle(Object event) {
        if (event instanceof RequestVote m) {
            onRequestVote(m);
        } else if (event instanceof VoteReply m) {
            onVoteReply(m);
        } else if (event instanceof AppendEntries m) {
            onAppendEntries(m);
        } else if (event instanceof AppendReply m) {
            onAppendReply(m);
        } else if (event instanceof Proposal p) {
            onProposal(p);
        }
    }

    private void onTimer(long now) {
        if (status == NodeStatus.LEADER) {
            if (now < heartbeatDeadline) {
                return;
            }
            if (!heardFromMajoritySince(now - timing.electionTimeoutMaxNanos())) {
                // Without this a partitioned leader would believe it leads forever.
                log.warn("Node {} lost contact with a majority; stepping down (term {})", id, currentTerm);
                becomeFollower();
                return;
            }
            broadcastAppendEntries();
            heartbeatDeadline = now + timing.heartbeatNanos();
        } else if (now >= electionDeadline) {
            if (members.contains(id)) {
                startElection();
            } else {
                resetElectionTimer(); // not a voting member yet; wait to hear from a leader
            }
        }
    }

    // ------------------------------------------------------------------ elections

    /** All servers: a message with a higher term means we are out of date. */
    private void updateTerm(long term) {
        if (term > currentTerm) {
            currentTerm = term;
            votedFor = null;
            leaderId = null;
            if (status != NodeStatus.FOLLOWER) {
                becomeFollower();
            }
        }
    }

    private void becomeFollower() {
        if (status == NodeStatus.LEADER) {
            failPending("node " + id + " lost leadership; the proposal may or may not commit");
            clearLeaderState();
        }
        if (status != NodeStatus.FOLLOWER) {
            log.info("Node {} -> FOLLOWER (term {})", id, currentTerm);
        }
        status = NodeStatus.FOLLOWER;
        leaderId = null;
        votes.clear();
        resetElectionTimer();
    }

    private void startElection() {
        currentTerm++;
        votedFor = id;
        status = NodeStatus.CANDIDATE;
        leaderId = null;
        votes.clear();
        votes.add(id);
        resetElectionTimer();
        log.info("Node {} -> CANDIDATE (term {})", id, currentTerm);
        if (isMajority(votes)) {
            becomeLeader(); // single-member cluster
            return;
        }
        RequestVote request = new RequestVote(currentTerm, id, lastLogIndex(), lastLogTerm());
        for (String peer : peers()) {
            send(peer, request);
        }
    }

    private void onRequestVote(RequestVote m) {
        updateTerm(m.term());
        // Election restriction (§5.4.1): only vote for a candidate whose log is at least as up to date.
        boolean logOk = m.lastLogTerm() > lastLogTerm()
                || (m.lastLogTerm() == lastLogTerm() && m.lastLogIndex() >= lastLogIndex());
        boolean grant = m.term() == currentTerm && logOk
                && (votedFor == null || votedFor.equals(m.candidateId()));
        if (grant) {
            votedFor = m.candidateId();
            resetElectionTimer();
        }
        send(m.candidateId(), new VoteReply(currentTerm, id, grant));
    }

    private void onVoteReply(VoteReply m) {
        updateTerm(m.term());
        if (status != NodeStatus.CANDIDATE || m.term() != currentTerm || !m.granted()) {
            return;
        }
        votes.add(m.voterId());
        if (isMajority(votes)) {
            becomeLeader();
        }
    }

    private void becomeLeader() {
        status = NodeStatus.LEADER;
        leaderId = id;
        votes.clear();
        clearLeaderState();
        syncPeerProgress();
        log.info("Node {} -> LEADER (term {}, members {})", id, currentTerm, sorted(members));
        // A leader may only count replicas for entries of its own term (§5.4.2). Appending a no-op
        // right away lets it commit, which also commits everything before it.
        append(LogEntry.noop(currentTerm));
        termStartIndex = lastLogIndex();
        broadcastAppendEntries();
        heartbeatDeadline = System.nanoTime() + timing.heartbeatNanos();
        advanceCommitIndex();
    }

    // ------------------------------------------------------------------ replication

    private void broadcastAppendEntries() {
        for (String peer : peers()) {
            sendAppendEntries(peer);
        }
    }

    private void sendAppendEntries(String peer) {
        long prev = nextIndex.get(peer) - 1;
        int from = (int) prev;
        int to = (int) Math.min(entries.size(), prev + MAX_ENTRIES_PER_APPEND);
        List<LogEntry> batch = from < to ? List.copyOf(entries.subList(from, to)) : List.of();
        send(peer, new AppendEntries(currentTerm, id, prev, termAt(prev), batch, commitIndex));
    }

    private void onAppendEntries(AppendEntries m) {
        updateTerm(m.term());
        if (m.term() < currentTerm) {
            send(m.leaderId(), new AppendReply(currentTerm, id, false, 0, 0)); // tells a stale leader to step down
            return;
        }
        if (status == NodeStatus.LEADER) {
            throw new IllegalStateException("Election safety violated: " + m.leaderId() + " and " + id
                    + " both lead term " + currentTerm);
        }
        if (status == NodeStatus.CANDIDATE) {
            becomeFollower(); // someone else won this term
        }
        if (!m.leaderId().equals(leaderId)) {
            leaderId = m.leaderId();
            log.info("Node {} follows leader {} (term {})", id, leaderId, currentTerm);
        }
        resetElectionTimer();

        // Consistency check: our log must contain the entry the leader's new entries follow.
        long prev = m.prevLogIndex();
        if (prev > lastLogIndex()) {
            send(leaderId, new AppendReply(currentTerm, id, false, 0, lastLogIndex() + 1));
            return;
        }
        if (termAt(prev) != m.prevLogTerm()) {
            long conflictTerm = termAt(prev);
            long first = prev;
            while (first > 1 && termAt(first - 1) == conflictTerm) {
                first--;
            }
            send(leaderId, new AppendReply(currentTerm, id, false, 0, first));
            return;
        }

        long index = prev;
        boolean configChanged = false;
        for (LogEntry entry : m.entries()) {
            index++;
            if (index <= lastLogIndex()) {
                if (termAt(index) == entry.term()) {
                    continue; // already have it; never truncate on a duplicate or reordered message
                }
                if (index <= commitIndex) {
                    throw new IllegalStateException("Leader " + leaderId + " tried to overwrite committed entry "
                            + index + " on node " + id);
                }
                entries.subList((int) index - 1, entries.size()).clear();
                configChanged = true;
            }
            entries.add(entry);
            configChanged |= entry.type() == LogEntry.Type.CONFIG;
        }
        if (configChanged) {
            members = latestConfig();
            log.info("Node {} now sees members {}", id, sorted(members));
        }

        long lastNew = prev + m.entries().size();
        long newCommit = Math.min(m.leaderCommit(), lastNew);
        if (newCommit > commitIndex) {
            commitIndex = newCommit;
            applyCommitted();
        }
        send(leaderId, new AppendReply(currentTerm, id, true, lastNew, 0));
    }

    private void onAppendReply(AppendReply m) {
        updateTerm(m.term());
        String peer = m.followerId();
        if (status != NodeStatus.LEADER || m.term() != currentTerm || !nextIndex.containsKey(peer)) {
            return;
        }
        lastHeardFrom.put(peer, System.nanoTime());
        if (m.success()) {
            matchIndex.put(peer, Math.max(matchIndex.get(peer), m.matchIndex()));
            nextIndex.put(peer, Math.max(nextIndex.get(peer), m.matchIndex() + 1));
            advanceCommitIndex();
        } else {
            long retryFrom = Math.max(1, Math.min(nextIndex.get(peer) - 1, m.conflictIndex()));
            nextIndex.put(peer, Math.max(matchIndex.get(peer) + 1, retryFrom));
        }
        if (nextIndex.get(peer) <= lastLogIndex()) {
            sendAppendEntries(peer); // keep a lagging follower catching up without waiting for a heartbeat
        }
    }

    private void advanceCommitIndex() {
        // Only entries from the current term are committed by counting replicas (§5.4.2, Figure 8).
        for (long n = lastLogIndex(); n > commitIndex && termAt(n) == currentTerm; n--) {
            if (replicatedOnMajority(n)) {
                commitIndex = n;
                applyCommitted();
                return;
            }
        }
    }

    private boolean replicatedOnMajority(long index) {
        int count = 0;
        for (String member : members) {
            long match = member.equals(id) ? lastLogIndex() : matchIndex.getOrDefault(member, 0L);
            if (match >= index) {
                count++;
            }
        }
        return count > members.size() / 2;
    }

    private void applyCommitted() {
        boolean stateChanged = false;
        List<Runnable> replies = new ArrayList<>();
        while (lastApplied < commitIndex) {
            lastApplied++;
            long index = lastApplied;
            LogEntry entry = entryAt(index);
            if (entry.type() == LogEntry.Type.COMMAND) {
                Command c = entry.command();
                switch (c.op()) {
                    case SET -> stateMachine.put(c.key(), c.value());
                    case DELETE -> stateMachine.remove(c.key());
                }
                stateChanged = true;
            }
            Pending p = pending.remove(index);
            if (p != null) {
                if (p.term() == entry.term()) {
                    replies.add(() -> p.reply().complete(new Receipt(index, entry.term(), id)));
                } else {
                    replies.add(() -> p.reply().completeExceptionally(new ProposalRejectedException(
                            Reason.LEADERSHIP_LOST, leaderId, "entry " + index + " was replaced by another leader's entry")));
                }
            }
        }
        if (stateChanged) {
            stateSnapshot = Map.copyOf(stateMachine);
        }
        // Publish before answering, so a client that reads this node right after its commit sees it applied.
        publishView();
        replies.forEach(Runnable::run);
    }

    // ------------------------------------------------------------------ client proposals

    private void onProposal(Proposal p) {
        if (status != NodeStatus.LEADER) {
            p.reply().completeExceptionally(new ProposalRejectedException(Reason.NOT_LEADER, leaderId,
                    "node " + id + " is not the leader"));
            return;
        }
        LogEntry entry;
        if (p.newMember() != null) {
            // Single-server membership change (Raft dissertation §4.1): one at a time, and only once this
            // leader has committed an entry from its own term.
            if (commitIndex < termStartIndex || hasUncommittedConfig()) {
                p.reply().completeExceptionally(new ProposalRejectedException(Reason.RETRY_LATER, id,
                        "a membership change is already in progress"));
                return;
            }
            Set<String> next = new HashSet<>(members);
            next.add(p.newMember());
            entry = LogEntry.config(currentTerm, next);
        } else {
            entry = LogEntry.command(currentTerm, p.command());
        }
        append(entry);
        pending.put(lastLogIndex(), new Pending(currentTerm, p.reply()));
        broadcastAppendEntries();
        advanceCommitIndex(); // a single-member cluster commits immediately
    }

    private void append(LogEntry entry) {
        entries.add(entry);
        if (entry.type() == LogEntry.Type.CONFIG) {
            members = entry.members(); // takes effect as soon as it is in the log, committed or not
            log.info("Node {} now sees members {}", id, sorted(members));
            syncPeerProgress();
        }
    }

    // ------------------------------------------------------------------ helpers

    private void syncPeerProgress() {
        long now = System.nanoTime();
        for (String peer : peers()) {
            nextIndex.putIfAbsent(peer, lastLogIndex() + 1);
            matchIndex.putIfAbsent(peer, 0L);
            lastHeardFrom.putIfAbsent(peer, now);
        }
    }

    private void clearLeaderState() {
        nextIndex.clear();
        matchIndex.clear();
        lastHeardFrom.clear();
        termStartIndex = 0;
    }

    private boolean heardFromMajoritySince(long since) {
        int count = members.contains(id) ? 1 : 0;
        for (String peer : peers()) {
            if (lastHeardFrom.getOrDefault(peer, Long.MIN_VALUE) >= since) {
                count++;
            }
        }
        return count > members.size() / 2;
    }

    private boolean isMajority(Set<String> acks) {
        int count = 0;
        for (String member : members) {
            if (acks.contains(member)) {
                count++;
            }
        }
        return count > members.size() / 2;
    }

    private boolean hasUncommittedConfig() {
        for (long i = commitIndex + 1; i <= lastLogIndex(); i++) {
            if (entryAt(i).type() == LogEntry.Type.CONFIG) {
                return true;
            }
        }
        return false;
    }

    private Set<String> latestConfig() {
        for (int i = entries.size() - 1; i >= 0; i--) {
            if (entries.get(i).type() == LogEntry.Type.CONFIG) {
                return entries.get(i).members();
            }
        }
        return Set.of();
    }

    private List<String> peers() {
        List<String> peers = new ArrayList<>(members);
        peers.remove(id);
        return peers;
    }

    private void failPending(String message) {
        for (Pending p : pending.values()) {
            p.reply().completeExceptionally(new ProposalRejectedException(Reason.LEADERSHIP_LOST, null, message));
        }
        pending.clear();
    }

    private void rejectQueuedProposals() {
        Object event;
        while ((event = inbox.poll()) != null) {
            if (event instanceof Proposal p) {
                p.reply().completeExceptionally(new ProposalRejectedException(Reason.NODE_STOPPED, null,
                        "node " + id + " stopped before handling the proposal"));
            }
        }
    }

    private void resetElectionTimer() {
        long timeout = ThreadLocalRandom.current()
                .nextLong(timing.electionTimeoutMinNanos(), timing.electionTimeoutMaxNanos() + 1);
        electionDeadline = System.nanoTime() + timeout;
    }

    private void send(String to, Message message) {
        transport.send(id, to, message);
    }

    private long lastLogIndex() {
        return entries.size();
    }

    private long lastLogTerm() {
        return termAt(lastLogIndex());
    }

    private long termAt(long index) {
        return index == 0 ? 0 : entryAt(index).term();
    }

    private LogEntry entryAt(long index) {
        return entries.get((int) index - 1);
    }

    private void publishView() {
        view = new NodeView(id, status, currentTerm, votedFor, leaderId, commitIndex, lastApplied,
                lastLogIndex(), sorted(members), stateSnapshot);
    }

    private static List<String> sorted(Set<String> ids) {
        return ids.stream().sorted(BY_ID).toList();
    }

    private static void joinQuietly(Thread thread) {
        boolean interrupted = false;
        while (true) {
            try {
                thread.join();
                break;
            } catch (InterruptedException e) {
                interrupted = true;
            }
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    @Override
    public String toString() {
        return "Node[" + id + "]";
    }
}
