package org.example.raft.enums;

public enum NodeStatus {
    STARTING,
    FOLLOWER,
    CANDIDATE,
    LEADER,
    STOPPED,
    FAILED
}
