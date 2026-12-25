package org.example.raft.nodes;

import org.example.raft.protocol.Rpc.Message;

import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * A simulated network between nodes in one JVM. Sending a message only drops it into the target's
 * inbox; the target's own thread handles it. Isolating a node cuts all of its links, which is how you
 * reproduce a network partition locally.
 */
public final class InMemoryNetwork implements Transport {
    private final Map<String, Node> nodes = new ConcurrentHashMap<>();
    private final Set<String> isolated = ConcurrentHashMap.newKeySet();

    public void register(Node node) {
        nodes.put(node.id(), node);
    }

    public void unregister(String nodeId) {
        nodes.remove(nodeId);
        isolated.remove(nodeId);
    }

    public void isolate(String nodeId) {
        isolated.add(nodeId);
    }

    public void heal(String nodeId) {
        isolated.remove(nodeId);
    }

    public boolean isIsolated(String nodeId) {
        return isolated.contains(nodeId);
    }

    @Override
    public void send(String from, String to, Message message) {
        if (isolated.contains(from) || isolated.contains(to)) {
            return; // dropped, as if the cable were cut
        }
        Node target = nodes.get(to);
        if (target != null) {
            target.deliver(message);
        }
    }
}
