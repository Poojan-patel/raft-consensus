package org.example.raft.nodes;

import lombok.Getter;
import lombok.Setter;
import org.example.raft.enums.Command;
import org.example.raft.enums.NodeStatus;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicInteger;

@Getter
public class Node {
    public String id;
    @Setter
    public NodeStatus nodeStatus;
    @Setter
    public String currentPrimary;
    @Setter
    public long lastRenewal;
    public long timeToRenewal;
    public long downDetector;
    public List<String> logs;
    public volatile boolean receivedAtLeastOnePingFromNewPrimary;

    private final Semaphore semaphore;

    public static AtomicInteger counter = new AtomicInteger(1);

    public Node(String currentPrimary, long lastRenewal, long timeToRenewal, long downDetector) {
        this.nodeStatus = NodeStatus.SPINNING_UP;
        this.currentPrimary = currentPrimary;
        this.lastRenewal = lastRenewal;
        this.timeToRenewal = timeToRenewal;
        this.id = String.valueOf(counter.getAndIncrement());
        this.downDetector = downDetector;
        this.logs = new ArrayList<>();
        this.semaphore = new Semaphore(1);
    }

    public String inboundRequest(String nodeId, Command cmd) {
        if (nodeStatus == NodeStatus.DEAD){
            return "UNAVAILABLE";
        }
        if (cmd == Command.REMOVE){
            nodeStatus = NodeStatus.DEAD;
            return "DEAD";
        }
        try {
            semaphore.acquire();
            if (Objects.equals(nodeId, currentPrimary)){
                switch (cmd) {
                    case PING -> {
                        logs.add("PING by " + nodeId);
                        lastRenewal = System.currentTimeMillis();
                    }
                    case ELECT -> {
                        logs.add("Primary elected as " + nodeId);
                        lastRenewal = System.currentTimeMillis();
                    }
                }
                receivedAtLeastOnePingFromNewPrimary = true;
            } else {
                long curTime = System.currentTimeMillis();
                synchronized (this) {
                    switch (cmd) {
                        case PING -> {
                            if(lastRenewal < curTime && lastRenewal + timeToRenewal > curTime){
                                if(receivedAtLeastOnePingFromNewPrimary){
                                    logs.add("This primary cannot be selected " + nodeId);
                                    return "Primary cannot be selected";
                                } else {
                                    lastRenewal = curTime;
                                    logs.add("Primary switched from " + currentPrimary + " to " + nodeId);
                                    currentPrimary = nodeId;
                                }
                            } else {
                                logs.add("Unrecognised ping from " + nodeId);
                                return "Primary unrecognised";
                            }
                        }
                        case ELECT -> {
                            if(lastRenewal + timeToRenewal < curTime) {
                                currentPrimary = nodeId;
                                lastRenewal = curTime;
                                logs.add("Primary changed to " + nodeId);
                            } else {
                                logs.add("Primary cannot be changed to " + nodeId);
                                return "Primary cannot be elected as of now";
                            }
                        }
                    }
                }
            }
            return "DONE";
        } catch (InterruptedException e) {
            throw new RuntimeException(e);
        } finally {
            semaphore.release();
        }
    }

}
