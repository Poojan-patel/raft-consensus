package org.example.raft.nodes;

import org.example.raft.enums.NodeStatus;

import java.util.List;
import java.util.Map;

/**
 * An immutable snapshot of a node, published by the node's own thread. Safe to read from anywhere;
 * {@code state} is this node's copy of the state machine and can lag behind the leader's.
 */
public record NodeView(String id, NodeStatus status, long term, String votedFor, String leaderId,
                       long commitIndex, long lastApplied, long lastLogIndex,
                       List<String> members, Map<String, String> state) {
}
