package org.example.raft.service;

public class ClusterException extends RuntimeException {

    public enum Reason {
        NOT_STARTED,
        NOT_FOUND,
        BAD_REQUEST,
        /** No leader could take the request; nothing was appended. Safe to retry. */
        UNAVAILABLE,
        /** A leader appended the request but it was not confirmed committed in time. It may still commit. */
        OUTCOME_UNKNOWN
    }

    private final Reason reason;

    public ClusterException(Reason reason, String message) {
        super(message);
        this.reason = reason;
    }

    public Reason reason() {
        return reason;
    }
}
