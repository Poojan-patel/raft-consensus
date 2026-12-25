package org.example.raft.nodes;

import org.example.raft.enums.NodeStatus;
import org.example.raft.protocol.RaftException;
import org.example.raft.protocol.RaftException.Reason;
import org.example.raft.protocol.RaftProtocol.AppendEntries;
import org.example.raft.protocol.RaftProtocol.AppendResponse;
import org.example.raft.protocol.RaftProtocol.ClientCommand;
import org.example.raft.protocol.RaftProtocol.Entry;
import org.example.raft.protocol.RaftProtocol.EntryType;
import org.example.raft.protocol.RaftProtocol.Membership;
import org.example.raft.protocol.RaftProtocol.Message;
import org.example.raft.protocol.RaftProtocol.NodeView;
import org.example.raft.protocol.RaftProtocol.Receipt;
import org.example.raft.protocol.RaftProtocol.RequestVote;
import org.example.raft.protocol.RaftProtocol.VoteResponse;
import org.example.raft.storage.RaftStore;
import org.example.raft.storage.RaftStore.PersistentState;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;

public final class Node implements AutoCloseable {
    private static final Logger log = LoggerFactory.getLogger(Node.class);
    private static final long HEARTBEAT_NANOS = TimeUnit.MILLISECONDS.toNanos(75);
    private static final long MIN_ELECTION_NANOS = TimeUnit.MILLISECONDS.toNanos(250);
    private static final long MAX_ELECTION_NANOS = TimeUnit.MILLISECONDS.toNanos(500);
    private static final int MAILBOX_CAPACITY = 1024;
    private static final int MAX_APPEND_BATCH = 64;

    private final String id;
    private final Membership initialMembership;
    private final RaftStore store;
    private final BiConsumer<String, Message> send;
    private final ArrayBlockingQueue<Event> mailbox = new ArrayBlockingQueue<>(MAILBOX_CAPACITY);
    private final Object lifecycleLock = new Object();
    private final Thread worker;
    private final List<Entry> entries;
    private final Set<String> votes = new HashSet<>();
    private final Map<String, ReplicationProgress> replication = new HashMap<>();
    private final Map<String, Receipt> receipts = new HashMap<>();
    private final Map<String, List<CompletableFuture<Receipt>>> pendingCommands = new HashMap<>();
    private final List<CompletableFuture<Membership>> pendingMembership = new ArrayList<>();

    private volatile NodeView view;
    private volatile boolean accepting;
    private boolean started;
    private boolean closed;

    // Only the worker uses mutable Raft state after construction.
    private NodeStatus status = NodeStatus.STARTING;
    private long currentTerm;
    private String votedFor;
    private String leaderId;
    private long commitIndex;
    private long lastApplied;
    private Membership membership;
    private long membershipIndex;
    private Membership committedMembership;
    private boolean wasCommittedVoter;
    private long electionDeadline;
    private long heartbeatDeadline;
    private long nextRequestId;
    private boolean replicationNeeded;

    public Node(String id, Membership initialMembership, RaftStore store, BiConsumer<String, Message> send) {
        this.id = Objects.requireNonNull(id);
        this.initialMembership = Objects.requireNonNull(initialMembership);
        this.store = Objects.requireNonNull(store);
        this.send = Objects.requireNonNull(send);

        PersistentState saved = store.load();
        currentTerm = saved.currentTerm();
        votedFor = saved.votedFor();
        entries = new ArrayList<>(saved.log());
        commitIndex = saved.commitIndex();
        refreshMembership();
        committedMembership = membershipAt(commitIndex);
        wasCommittedVoter = isVoter(initialMembership, id);
        publishView();

        worker = new Thread(this::run, "raft-node-" + id);
    }

    public void start() {
        synchronized (lifecycleLock) {
            if (closed) {
                throw unavailable();
            }
            if (started) {
                return;
            }
            started = true;
            accepting = true;
            worker.start();
        }
    }

    public boolean receive(String from, Message message) {
        return offer(new PeerMessage(Objects.requireNonNull(from), Objects.requireNonNull(message)));
    }

    public CompletableFuture<Receipt> submit(ClientCommand command) {
        CompletableFuture<Receipt> result = new CompletableFuture<>();
        if (!offer(new CommandRequest(Objects.requireNonNull(command), result))) {
            result.completeExceptionally(unavailable());
        }
        return result;
    }

    public CompletableFuture<Membership> reconfigure(Set<String> voters) {
        CompletableFuture<Membership> result = new CompletableFuture<>();
        if (!offer(new MembershipRequest(Set.copyOf(voters), result))) {
            result.completeExceptionally(unavailable());
        }
        return result;
    }

    public NodeView view() {
        return view;
    }

    @Override
    public void close() {
        synchronized (lifecycleLock) {
            closed = true;
            accepting = false;
            if (!started) {
                status = NodeStatus.STOPPED;
                publishView();
                return;
            }
            mailbox.offer(WakeUp.INSTANCE);
        }
        if (Thread.currentThread() == worker) {
            return;
        }
        boolean interrupted = false;
        while (worker.isAlive()) {
            try {
                worker.join();
            } catch (InterruptedException e) {
                interrupted = true;
            }
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    private boolean offer(Event event) {
        synchronized (lifecycleLock) {
            return accepting && mailbox.offer(event);
        }
    }

    private void run() {
        NodeStatus terminalStatus = NodeStatus.STOPPED;
        Event event = null;
        try {
            status = NodeStatus.FOLLOWER;
            resetElectionDeadline();
            applyCommitted();
            publishView();
            retireIfRemoved();

            while (accepting) {
                if (status == NodeStatus.LEADER || isVoter(membership, id)) {
                    long deadline = status == NodeStatus.LEADER ? heartbeatDeadline : electionDeadline;
                    long timeRemaining = deadline - System.nanoTime();
                    if (timeRemaining <= 0) {
                        onTimer();
                        driveLeader();
                        continue;
                    }
                    event = mailbox.poll(timeRemaining, TimeUnit.NANOSECONDS);
                } else {
                    event = mailbox.take();
                }
                if (event != null && accepting) {
                    handleEvent(event);
                    driveLeader();
                    event = null;
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (RuntimeException e) {
            terminalStatus = NodeStatus.FAILED;
            log.error("Raft worker {} failed", id, e);
        } finally {
            stopAccepting();
            status = terminalStatus;
            leaderId = null;
            NodeView consistent = view;
            view = new NodeView(id, status, consistent.term(), null, consistent.commitIndex(),
                    consistent.membership(), consistent.committedMembership());
            RaftException failure = unavailable();
            failPending(failure);
            if (event != null) {
                failEvent(event, failure);
            }
            Event queued;
            while ((queued = mailbox.poll()) != null) {
                failEvent(queued, failure);
            }
        }
    }

    private void onTimer() {
        if (status == NodeStatus.LEADER) {
            pruneCompletedWaiters();
            replicationNeeded = true;
        } else {
            startElection();
        }
    }

    private void handleEvent(Event event) {
        if (event instanceof PeerMessage peer) {
            handleMessage(peer.from(), peer.message());
        } else if (event instanceof CommandRequest request) {
            handleCommand(request);
        } else if (event instanceof MembershipRequest request) {
            handleReconfiguration(request);
        }
    }

    private void handleMessage(String from, Message message) {
        if (from.equals(id)) {
            return;
        }
        if (message instanceof RequestVote vote) {
            handleRequestVote(from, vote);
        } else if (message instanceof VoteResponse response) {
            handleVoteResponse(from, response);
        } else if (message instanceof AppendEntries append) {
            handleAppendEntries(from, append);
        } else if (message instanceof AppendResponse response) {
            handleAppendResponse(from, response);
        }
    }

    private void startElection() {
        status = NodeStatus.CANDIDATE;
        currentTerm++;
        votedFor = id;
        leaderId = null;
        votes.clear();
        votes.add(id);
        resetElectionDeadline();
        persist();
        publishView();

        if (membership.hasQuorum(votes::contains)) {
            becomeLeader();
            return;
        }
        RequestVote request = new RequestVote(currentTerm, lastLogIndex(), termAt(lastLogIndex()));
        for (String peer : membership.voters()) {
            if (!peer.equals(id)) {
                sendMessage(peer, request);
            }
        }
    }

    private void handleRequestVote(String from, RequestVote request) {
        if (request.term() < currentTerm || !isVoter(membership, from)) {
            sendMessage(from, new VoteResponse(currentTerm, false));
            return;
        }
        if (request.term() > currentTerm) {
            becomeFollower(request.term(), null);
        }
        boolean canVote = isVoter(membership, id) && (votedFor == null || votedFor.equals(from));
        long localLastTerm = termAt(lastLogIndex());
        boolean upToDate = request.lastLogTerm() > localLastTerm
                || (request.lastLogTerm() == localLastTerm && request.lastLogIndex() >= lastLogIndex());
        boolean granted = canVote && upToDate;
        if (granted) {
            if (!from.equals(votedFor)) {
                votedFor = from;
                persist();
            }
            resetElectionDeadline();
        }
        sendMessage(from, new VoteResponse(currentTerm, granted));
    }

    private void handleVoteResponse(String from, VoteResponse response) {
        if (!isVoter(membership, from)) {
            return;
        }
        if (response.term() > currentTerm) {
            becomeFollower(response.term(), null);
        } else if (status == NodeStatus.CANDIDATE && response.term() == currentTerm && response.granted()) {
            votes.add(from);
            if (membership.hasQuorum(votes::contains)) {
                becomeLeader();
            }
        }
    }

    private void becomeLeader() {
        status = NodeStatus.LEADER;
        leaderId = id;
        votes.clear();
        replication.clear();
        // A committed entry from this term also commits all preceding entries.
        appendAsLeader(Entry.noOp(currentTerm));
        publishView();
    }

    private void becomeFollower(long term, String leader) {
        if (term > currentTerm) {
            currentTerm = term;
            votedFor = null;
            persist();
        }
        if (status != NodeStatus.FOLLOWER) {
            resetElectionDeadline();
        }
        status = NodeStatus.FOLLOWER;
        leaderId = leader;
        votes.clear();
        replication.clear();
        replicationNeeded = false;
        publishView();
        failPending(notLeader());
    }

    private void handleAppendEntries(String from, AppendEntries request) {
        if (request.term() < currentTerm) {
            rejectAppend(from, request, lastLogIndex() + 1);
            return;
        }
        if (request.term() > currentTerm || status != NodeStatus.FOLLOWER || !from.equals(leaderId)) {
            becomeFollower(request.term(), from);
        }
        resetElectionDeadline();

        long previous = request.prevLogIndex();
        if (previous > lastLogIndex()) {
            rejectAppend(from, request, lastLogIndex() + 1);
            return;
        }
        if (termAt(previous) != request.prevLogTerm()) {
            long conflictIndex = previous;
            long conflictTerm = termAt(previous);
            while (conflictIndex > 1 && termAt(conflictIndex - 1) == conflictTerm) {
                conflictIndex--;
            }
            rejectAppend(from, request, conflictIndex);
            return;
        }

        long index = previous + 1;
        int offset = 0;
        while (index <= lastLogIndex() && offset < request.entries().size()) {
            Entry incoming = request.entries().get(offset);
            if (termAt(index) != incoming.term()) {
                if (index <= commitIndex) {
                    rejectAppend(from, request, commitIndex + 1);
                    return;
                }
                break;
            }
            index++;
            offset++;
        }
        boolean changed = offset < request.entries().size();
        if (changed) {
            truncateFrom(index);
            for (; offset < request.entries().size(); offset++) {
                append(request.entries().get(offset));
            }
        }

        long matched = previous + request.entries().size();
        long nextCommit = Math.min(request.leaderCommit(), matched);
        if (nextCommit > commitIndex) {
            commitIndex = nextCommit;
            changed = true;
        }
        if (changed) {
            persist();
            List<Runnable> completed = applyCommitted();
            publishView();
            completed.forEach(Runnable::run);
        }
        sendMessage(from, new AppendResponse(currentTerm, request.requestId(), true, matched, 0));
        retireIfRemoved();
    }

    private void rejectAppend(String from, AppendEntries request, long conflictIndex) {
        // Echo the attempted prefix index so the leader can discard reordered rejections.
        sendMessage(from, new AppendResponse(currentTerm, request.requestId(), false,
                request.prevLogIndex(), conflictIndex));
    }

    private void handleAppendResponse(String from, AppendResponse response) {
        if (response.term() > currentTerm && isVoter(membership, from)) {
            becomeFollower(response.term(), null);
            return;
        }
        if (status != NodeStatus.LEADER || response.term() != currentTerm) {
            return;
        }
        ReplicationProgress progress = replication.get(from);
        if (progress == null || response.requestId() > progress.lastRequestId) {
            return;
        }
        if (response.success()) {
            long matched = response.matchIndex();
            if (matched > progress.matchIndex && matched <= lastLogIndex()) {
                progress.matchIndex = matched;
                progress.nextIndex = matched + 1;
                if (matched < lastLogIndex()) {
                    sendAppend(from, progress);
                }
            }
        } else {
            long attemptedPrefix = response.matchIndex();
            if (attemptedPrefix == progress.nextIndex - 1 && attemptedPrefix > progress.matchIndex) {
                progress.nextIndex = Math.max(progress.matchIndex + 1,
                        Math.min(attemptedPrefix, response.conflictIndex()));
                sendAppend(from, progress);
            }
        }
    }

    private void handleCommand(CommandRequest request) {
        CompletableFuture<Receipt> future = request.result();
        if (status != NodeStatus.LEADER) {
            future.completeExceptionally(notLeader());
            return;
        }
        if (future.isDone()) {
            return;
        }
        String requestId = request.command().requestId();
        Receipt existing = receipts.get(requestId);
        if (existing != null) {
            if (existing.payload().equals(request.command().payload())) {
                future.complete(existing);
            } else {
                future.completeExceptionally(conflictingCommand(requestId));
            }
            return;
        }

        ClientCommand uncommitted = findUncommittedCommand(requestId);
        if (uncommitted != null && !uncommitted.equals(request.command())) {
            future.completeExceptionally(conflictingCommand(requestId));
            return;
        }
        List<CompletableFuture<Receipt>> waiters = pendingCommands.computeIfAbsent(requestId,
                ignored -> new ArrayList<>());
        waiters.removeIf(CompletableFuture::isDone);
        waiters.add(future);
        if (uncommitted == null) {
            appendAsLeader(Entry.command(currentTerm, request.command()));
        }
    }

    private ClientCommand findUncommittedCommand(String requestId) {
        for (long index = commitIndex + 1; index <= lastLogIndex(); index++) {
            Entry entry = entryAt(index);
            if (entry.type() == EntryType.COMMAND && entry.command().requestId().equals(requestId)) {
                return entry.command();
            }
        }
        return null;
    }

    private void handleReconfiguration(MembershipRequest request) {
        if (status != NodeStatus.LEADER) {
            request.result().completeExceptionally(notLeader());
            return;
        }
        if (request.result().isDone()) {
            return;
        }
        if (request.voters().isEmpty()) {
            request.result().completeExceptionally(new RaftException(Reason.INVALID_REQUEST,
                    "The voting membership must contain at least one node"));
            return;
        }
        Set<String> target = membership.joint() ? membership.newVoters() : membership.oldVoters();
        if (membership.joint() || membershipIndex > commitIndex) {
            if (target.equals(request.voters())) {
                addMembershipWaiter(request.result());
            } else {
                request.result().completeExceptionally(new RaftException(Reason.CONFLICT,
                        "Another membership change is in progress"));
            }
        } else if (target.equals(request.voters())) {
            request.result().complete(committedMembership);
        } else {
            Membership joint = new Membership(membership.oldVoters(), request.voters());
            addMembershipWaiter(request.result());
            appendAsLeader(Entry.membership(currentTerm, joint));
        }
    }

    private void addMembershipWaiter(CompletableFuture<Membership> waiter) {
        pendingMembership.removeIf(CompletableFuture::isDone);
        pendingMembership.add(waiter);
    }

    private void driveLeader() {
        if (status != NodeStatus.LEADER) {
            return;
        }
        advanceLeaderCommit();
        if (status == NodeStatus.LEADER && membership.joint() && membershipIndex <= commitIndex) {
            // The old and new voter sets must both commit the joint entry before this move.
            appendAsLeader(Entry.membership(currentTerm, Membership.stable(membership.newVoters())));
            advanceLeaderCommit();
        }
        if (status == NodeStatus.LEADER && replicationNeeded) {
            broadcast(Set.of());
        }
    }

    private void advanceLeaderCommit() {
        long replicated = majorityMatchIndex(membership.oldVoters());
        if (membership.joint()) {
            replicated = Math.min(replicated, majorityMatchIndex(membership.newVoters()));
        }
        if (replicated <= commitIndex || termAt(replicated) != currentTerm) {
            return;
        }

        commitIndex = replicated;
        persist();
        Membership previousCommitted = committedMembership;
        List<Runnable> completed = applyCommitted();
        if (wasRemoved()) {
            broadcast(previousCommitted.voters());
            becomeFollower(currentTerm, null);
            stopAccepting();
        } else if (!committedMembership.equals(previousCommitted)) {
            broadcast(previousCommitted.voters());
        } else {
            replicationNeeded = true;
        }
        publishView();
        completed.forEach(Runnable::run);
    }

    private long majorityMatchIndex(Set<String> voters) {
        if (voters.isEmpty()) {
            return 0;
        }
        long[] matches = voters.stream().mapToLong(this::matchIndex).sorted().toArray();
        return matches[(matches.length - 1) / 2];
    }

    private long matchIndex(String peer) {
        if (peer.equals(id)) {
            return lastLogIndex();
        }
        ReplicationProgress progress = replication.get(peer);
        return progress == null ? 0 : progress.matchIndex;
    }

    private boolean isVoter(Membership configuration, String peer) {
        return configuration.oldVoters().contains(peer) || configuration.newVoters().contains(peer);
    }

    private void broadcast(Set<String> additionalTargets) {
        Set<String> peers = new HashSet<>(membership.voters());
        peers.addAll(committedMembership.voters());
        peers.addAll(additionalTargets);
        peers.remove(id);
        replication.keySet().retainAll(peers);
        for (String peer : peers) {
            ReplicationProgress progress = replication.computeIfAbsent(peer,
                    ignored -> new ReplicationProgress(lastLogIndex() + 1));
            sendAppend(peer, progress);
        }
        replicationNeeded = false;
        heartbeatDeadline = System.nanoTime() + HEARTBEAT_NANOS;
    }

    private void sendAppend(String peer, ReplicationProgress progress) {
        long previous = progress.nextIndex - 1;
        int start = Math.toIntExact(previous);
        int end = Math.min(entries.size(), start + MAX_APPEND_BATCH);
        long requestId = ++nextRequestId;
        progress.lastRequestId = requestId;
        sendMessage(peer, new AppendEntries(currentTerm, previous, termAt(previous),
                entries.subList(start, end), commitIndex, requestId));
    }

    private void sendMessage(String peer, Message message) {
        try {
            send.accept(peer, message);
        } catch (RuntimeException e) {
            log.debug("Could not send a Raft message from {} to {}", id, peer, e);
        }
    }

    private List<Runnable> applyCommitted() {
        List<Runnable> completed = new ArrayList<>();
        while (lastApplied < commitIndex) {
            long index = ++lastApplied;
            Entry entry = entryAt(index);
            if (entry.type() == EntryType.COMMAND) {
                ClientCommand command = entry.command();
                Receipt receipt = receipts.computeIfAbsent(command.requestId(),
                        ignored -> new Receipt(command.requestId(), command.payload(), index, entry.term()));
                List<CompletableFuture<Receipt>> waiters = pendingCommands.remove(command.requestId());
                if (waiters != null) {
                    completed.add(() -> waiters.forEach(waiter -> waiter.complete(receipt)));
                }
            } else if (entry.type() == EntryType.MEMBERSHIP) {
                committedMembership = entry.membership();
                wasCommittedVoter |= isVoter(committedMembership, id);
                if (!committedMembership.joint() && index == membershipIndex && !pendingMembership.isEmpty()) {
                    Membership applied = committedMembership;
                    List<CompletableFuture<Membership>> waiters = List.copyOf(pendingMembership);
                    pendingMembership.clear();
                    completed.add(() -> waiters.forEach(waiter -> waiter.complete(applied)));
                }
            }
        }
        return completed;
    }

    private void appendAsLeader(Entry entry) {
        append(entry);
        persist();
        publishView();
        replicationNeeded = true;
    }

    private void append(Entry entry) {
        entries.add(entry);
        if (entry.type() == EntryType.MEMBERSHIP) {
            membership = entry.membership();
            membershipIndex = lastLogIndex();
        }
    }

    private void truncateFrom(long index) {
        entries.subList(Math.toIntExact(index - 1), entries.size()).clear();
        if (membershipIndex >= index) {
            refreshMembership();
        }
    }

    private void refreshMembership() {
        membershipIndex = membershipIndexAt(lastLogIndex());
        membership = membershipIndex == 0 ? initialMembership : entryAt(membershipIndex).membership();
    }

    private Membership membershipAt(long index) {
        long found = membershipIndexAt(index);
        return found == 0 ? initialMembership : entryAt(found).membership();
    }

    private long membershipIndexAt(long index) {
        while (index > 0 && entryAt(index).type() != EntryType.MEMBERSHIP) {
            index--;
        }
        return index;
    }

    private long lastLogIndex() {
        return entries.size();
    }

    private long termAt(long index) {
        return index == 0 ? 0 : entryAt(index).term();
    }

    private Entry entryAt(long index) {
        return entries.get(Math.toIntExact(index - 1));
    }

    private void persist() {
        store.save(new PersistentState(currentTerm, votedFor, entries, commitIndex));
    }

    private void resetElectionDeadline() {
        electionDeadline = System.nanoTime()
                + ThreadLocalRandom.current().nextLong(MIN_ELECTION_NANOS, MAX_ELECTION_NANOS);
    }

    private void publishView() {
        view = new NodeView(id, status, currentTerm, leaderId, commitIndex, membership, committedMembership);
    }

    private boolean wasRemoved() {
        return wasCommittedVoter && !committedMembership.joint() && !isVoter(committedMembership, id);
    }

    private void retireIfRemoved() {
        if (wasRemoved()) {
            stopAccepting();
        }
    }

    private void stopAccepting() {
        synchronized (lifecycleLock) {
            closed = true;
            accepting = false;
        }
    }

    private void pruneCompletedWaiters() {
        pendingCommands.values().removeIf(waiters -> {
            waiters.removeIf(CompletableFuture::isDone);
            return waiters.isEmpty();
        });
        pendingMembership.removeIf(CompletableFuture::isDone);
    }

    private void failPending(RaftException failure) {
        pendingCommands.values().forEach(waiters -> waiters.forEach(waiter -> waiter.completeExceptionally(failure)));
        pendingCommands.clear();
        pendingMembership.forEach(waiter -> waiter.completeExceptionally(failure));
        pendingMembership.clear();
    }

    private void failEvent(Event event, RaftException failure) {
        if (event instanceof CommandRequest request) {
            request.result().completeExceptionally(failure);
        } else if (event instanceof MembershipRequest request) {
            request.result().completeExceptionally(failure);
        }
    }

    private RaftException unavailable() {
        return new RaftException(Reason.UNAVAILABLE, "Node " + id + " is unavailable");
    }

    private RaftException notLeader() {
        String hint = leaderId == null ? "" : ". Known leader: " + leaderId;
        return new RaftException(Reason.NOT_LEADER, "Node " + id + " is a follower or candidate" + hint);
    }

    private RaftException conflictingCommand(String requestId) {
        return new RaftException(Reason.CONFLICT, "Request " + requestId + " already has a different payload");
    }

    private sealed interface Event permits PeerMessage, CommandRequest, MembershipRequest, WakeUp {
    }

    private record PeerMessage(String from, Message message) implements Event {
    }

    private record CommandRequest(ClientCommand command, CompletableFuture<Receipt> result) implements Event {
    }

    private record MembershipRequest(Set<String> voters, CompletableFuture<Membership> result) implements Event {
    }

    private enum WakeUp implements Event {
        INSTANCE
    }

    private static final class ReplicationProgress {
        private long nextIndex;
        private long matchIndex;
        private long lastRequestId;

        private ReplicationProgress(long nextIndex) {
            this.nextIndex = nextIndex;
        }
    }
}
