package org.example.raft.service;

import org.example.raft.enums.NodeStatus;
import org.example.raft.protocol.RaftProtocol.AppendEntries;
import org.example.raft.protocol.RaftProtocol.AppendResponse;
import org.example.raft.protocol.RaftProtocol.Message;
import org.example.raft.protocol.RaftProtocol.RequestVote;
import org.example.raft.protocol.RaftProtocol.VoteResponse;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

public final class ClusterTelemetry {
    private static final int HISTORY_SIZE = 512;

    private final String epoch = UUID.randomUUID().toString();
    private final Envelope[] history = new Envelope[HISTORY_SIZE];
    private long cursor;

    synchronized void record(String from, String to, Message message, boolean delivered) {
        MessageKind kind = kindOf(message);
        int entries = message instanceof AppendEntries append ? append.entries().size() : 0;
        Boolean accepted = null;
        if (message instanceof VoteResponse vote) {
            accepted = vote.granted();
        } else if (message instanceof AppendResponse append) {
            accepted = append.success();
        }

        long sequence = ++cursor;
        history[indexOf(sequence)] = new Envelope(sequence, System.currentTimeMillis(),
                from, to, kind, message.term(), entries, delivered, accepted);
        notifyAll();
    }

    synchronized Traffic read(String previousEpoch, long after) {
        if (!epoch.equals(previousEpoch) || after >= cursor) {
            return new Traffic(epoch, cursor, 0, List.of());
        }
        long first = Math.max(after + 1, cursor - history.length + 1);
        var messages = new ArrayList<Envelope>((int) (cursor - first + 1));
        for (long sequence = first; sequence <= cursor; sequence++) {
            messages.add(history[indexOf(sequence)]);
        }
        return new Traffic(epoch, cursor, first - after - 1, List.copyOf(messages));
    }

    synchronized void awaitTraffic(String previousEpoch, long after, long waitMillis) throws InterruptedException {
        if (epoch.equals(previousEpoch) && after == cursor) {
            wait(waitMillis);
        }
    }

    private static int indexOf(long sequence) {
        return (int) ((sequence - 1) % HISTORY_SIZE);
    }

    private static MessageKind kindOf(Message message) {
        if (message instanceof AppendEntries append) {
            return append.entries().isEmpty() ? MessageKind.HEARTBEAT : MessageKind.APPEND_ENTRIES;
        }
        if (message instanceof RequestVote) {
            return MessageKind.REQUEST_VOTE;
        }
        if (message instanceof VoteResponse) {
            return MessageKind.VOTE_RESPONSE;
        }
        return MessageKind.APPEND_RESPONSE;
    }

    public enum MessageKind {
        HEARTBEAT, APPEND_ENTRIES, APPEND_RESPONSE, REQUEST_VOTE, VOTE_RESPONSE
    }

    public record Envelope(long sequence, long timestamp, String from, String to, MessageKind kind,
                           long term, int entries, boolean delivered, Boolean accepted) {
    }

    public record Traffic(String epoch, long cursor, long skipped, List<Envelope> messages) {
    }

    public record NodeHealth(String id, NodeStatus status, long term, long commitIndex, boolean online,
                             boolean joining) {
    }

    public record Quorum(int online, int total, int required) {
    }

    public record Health(boolean started, String leaderId, Quorum quorum, Quorum newQuorum, List<NodeHealth> nodes) {
    }

    public record Snapshot(boolean started, String leaderId, Quorum quorum, Quorum newQuorum,
                           List<NodeHealth> nodes, Traffic traffic) {
        Snapshot(Health health, Traffic traffic) {
            this(health.started(), health.leaderId(), health.quorum(), health.newQuorum(), health.nodes(), traffic);
        }
    }
}
