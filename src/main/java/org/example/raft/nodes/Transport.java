package org.example.raft.nodes;

import org.example.raft.protocol.Rpc.Message;

/**
 * How a node reaches its peers. Delivery is fire-and-forget and may silently drop messages, exactly
 * like a real network; Raft's timeouts and retries are what make the protocol cope with that.
 */
@FunctionalInterface
public interface Transport {
    void send(String from, String to, Message message);
}
