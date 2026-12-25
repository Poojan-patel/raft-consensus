package org.example.raft.protocol;

import java.util.List;

/**
 * The messages Raft servers exchange (Raft paper, Figure 2). Every message carries the sender's term,
 * which is how stale leaders and candidates find out they are out of date.
 */
public final class Rpc {
    private Rpc() {
    }

    public sealed interface Message permits RequestVote, VoteReply, AppendEntries, AppendReply {
        long term();
    }

    public record RequestVote(long term, String candidateId, long lastLogIndex, long lastLogTerm) implements Message {
    }

    public record VoteReply(long term, String voterId, boolean granted) implements Message {
    }

    /** Doubles as the heartbeat when {@code entries} is empty. */
    public record AppendEntries(long term, String leaderId, long prevLogIndex, long prevLogTerm,
                                List<LogEntry> entries, long leaderCommit) implements Message {
        public AppendEntries {
            entries = List.copyOf(entries);
        }
    }

    /**
     * {@code matchIndex} is meaningful when {@code success}; otherwise {@code conflictIndex} tells the
     * leader where to retry from, so it can skip back a whole term at a time instead of one entry.
     */
    public record AppendReply(long term, String followerId, boolean success, long matchIndex, long conflictIndex)
            implements Message {
    }
}
