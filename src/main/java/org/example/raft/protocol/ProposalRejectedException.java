package org.example.raft.protocol;

/** Why a node could not commit a proposal. Thrown through the proposal's future, never across threads directly. */
public final class ProposalRejectedException extends RuntimeException {

    public enum Reason {
        /** This node is not the leader. {@link #leaderHint()} names the leader if the node knows it. */
        NOT_LEADER,
        /** The leader cannot take this right now (e.g. another membership change is in flight). */
        RETRY_LATER,
        /** The node stopped before it looked at the proposal; nothing was appended. */
        NODE_STOPPED,
        /** The proposal was appended, then the node lost leadership. It may or may not commit later. */
        LEADERSHIP_LOST
    }

    private final Reason reason;
    private final String leaderHint;

    public ProposalRejectedException(Reason reason, String leaderHint, String message) {
        super(message, null, false, false);
        this.reason = reason;
        this.leaderHint = leaderHint;
    }

    public Reason reason() {
        return reason;
    }

    public String leaderHint() {
        return leaderHint;
    }
}
