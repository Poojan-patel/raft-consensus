package org.example.raft.protocol;

import java.util.Objects;
import java.util.Set;

/**
 * One slot in the replicated log. Immutable, so the same instance can safely be handed to other
 * nodes' threads.
 */
public record LogEntry(long term, Type type, Command command, Set<String> members) {

    public enum Type {
        /** Appended by every new leader so it can commit entries left over from earlier terms. */
        NOOP,
        /** A client command for the state machine. */
        COMMAND,
        /** Cluster membership. Takes effect as soon as it is in a node's log, committed or not. */
        CONFIG
    }

    public LogEntry {
        Objects.requireNonNull(type);
        members = members == null ? null : Set.copyOf(members);
    }

    public static LogEntry noop(long term) {
        return new LogEntry(term, Type.NOOP, null, null);
    }

    public static LogEntry command(long term, Command command) {
        return new LogEntry(term, Type.COMMAND, Objects.requireNonNull(command), null);
    }

    public static LogEntry config(long term, Set<String> members) {
        return new LogEntry(term, Type.CONFIG, null, Objects.requireNonNull(members));
    }
}
