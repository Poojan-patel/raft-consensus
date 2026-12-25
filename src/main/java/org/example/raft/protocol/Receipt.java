package org.example.raft.protocol;

/** Proof that a proposal was committed: where it sits in the log and which leader committed it. */
public record Receipt(long index, long term, String leaderId) {
}
