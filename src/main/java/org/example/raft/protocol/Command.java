package org.example.raft.protocol;

/**
 * A client command applied to the replicated key-value state machine once it is committed.
 * Both operations are idempotent, so a client can safely retry one whose outcome it does not know.
 */
public record Command(Op op, String key, String value) {

    public enum Op {
        SET,
        DELETE
    }
}
