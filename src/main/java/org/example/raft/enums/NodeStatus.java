package org.example.raft.enums;

public enum NodeStatus {
    FOLLOWER,
    CANDIDATE,
    LEADER,
    /** Thread not running (suspended or crashed). Term, vote and log are kept for when it restarts. */
    STOPPED
}
