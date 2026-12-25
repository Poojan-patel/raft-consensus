package org.example.raft.protocol;

import java.util.Objects;

public final class RaftException extends RuntimeException {
    private final Reason reason;

    public RaftException(Reason reason, String message) {
        this(reason, message, null);
    }

    public RaftException(Reason reason, String message, Throwable cause) {
        super(message, cause);
        this.reason = Objects.requireNonNull(reason, "reason");
    }

    public Reason reason() {
        return reason;
    }

    public enum Reason {
        NOT_LEADER,
        UNAVAILABLE,
        CONFLICT,
        INVALID_REQUEST,
        NOT_FOUND
    }
}
