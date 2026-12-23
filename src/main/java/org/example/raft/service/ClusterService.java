package org.example.raft.service;

import lombok.Getter;
import lombok.extern.slf4j.Slf4j;
import org.example.raft.enums.Command;
import org.example.raft.enums.NodeStatus;
import org.example.raft.nodes.Node;
import org.springframework.stereotype.Service;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

@Slf4j
@Service
public class ClusterService {
    private final Map<String, Node> nodeMap;
    private final Map<String, Thread> nodeToThread;

    private final AtomicReference<Node> primaryNode;
    @Getter
    private final AtomicBoolean isClusterUp;
    private final List<String> cachedLiveNodes;

    private final Semaphore semaphore = new Semaphore(1);

    private final long HEALTH_CHECK_PING;
    private final long DOWN_DETECTOR;

    public ClusterService(){
        nodeMap = new ConcurrentHashMap<>();
        nodeToThread = new ConcurrentHashMap<>();
        cachedLiveNodes = new ArrayList<>();
        primaryNode = new AtomicReference<>();
        HEALTH_CHECK_PING = 5*1000;
        DOWN_DETECTOR = 75*100;
        isClusterUp = new AtomicBoolean(false);
    }

    public void start(){
        isClusterUp.compareAndExchange(false, true);
    }

    public String getPrimaryNode(){
        return Optional.ofNullable(primaryNode.get()).map(pn -> (pn == null) ?"NO_PRIMARY" :pn.getId()).get();
    }

    public String getNode(String nodeId){
        Node n = Optional.ofNullable(nodeMap.get(nodeId)).orElseThrow(()-> new RuntimeException("NodeId: " + nodeId + " does not exists"));
        if(n.getNodeStatus() == NodeStatus.DEAD){
            throw new RuntimeException("NodeId: " + nodeId + " is dead");
        }
        return n.getId();
    }

    public List<String> getAllLiveNodes(){
        if(!cachedLiveNodes.isEmpty()){
            log.info("Cache hit");
            return cachedLiveNodes;
        }
        log.info("Cache miss");
        synchronized (cachedLiveNodes){
            // quickly
            cachedLiveNodes.addAll(nodeMap.values().stream().filter(nd -> nd.getNodeStatus() != NodeStatus.DEAD).map(Node::getId).toList());
        }

        return cachedLiveNodes;
    }

    public String addNode(){
        String curPrimary = Optional.ofNullable(primaryNode.get()).map(Node::getId).orElse("");
        Node newNode = new Node(curPrimary, System.currentTimeMillis(), HEALTH_CHECK_PING, DOWN_DETECTOR);
        synchronized (cachedLiveNodes) {
            cachedLiveNodes.clear();
            nodeMap.put(newNode.getId(), newNode);
        }
        Thread nodeThread = new Thread(() -> {
            try {
                infiniteRun(newNode);
            } catch (InterruptedException e) {
                log.info("THREAD has been stopped for node : {}", newNode.getId());
            }
        });
        nodeToThread.put(newNode.getId(), nodeThread);
        nodeThread.start();
        return newNode.getId();
    }

    public void infiniteRun(Node node) throws InterruptedException {
        List<String> liveNodes = getAllLiveNodes();
        if(liveNodes.size() == 1){
            primaryNode.setPlain(node);
            node.setNodeStatus(NodeStatus.PRIMARY);
            node.setLastRenewal(System.currentTimeMillis());
        } else {
            node.setNodeStatus(NodeStatus.SECONDARY);
        }

        log.info("Hamster wheel started for: {}", node.getId());

        while (true) {
            long curTime = System.currentTimeMillis();
            if(primaryNode.getAcquire() == node) {
                if(node.getLastRenewal() + HEALTH_CHECK_PING > curTime){
                    log.info("No health check pings from: {}", node.getId());
                    Thread.sleep(1000);
                    continue;
                }
                int totalCnt = 1;
                int accepted = 1;
                int noResponse = 0;
                for(Node rem : nodeMap.values()){
                    if(rem == node || rem.getNodeStatus() == NodeStatus.DEAD){
                        continue;
                    }

                    String ans = rem.inboundRequest(node.getId(), Command.PING);
                    log.info("Inbound ping sent from : {} to : {} => {}", node.getId(), rem.getId(), ans);
                    totalCnt++;

                    switch (ans) {
                        case "UNAVAILABLE" -> noResponse++;
                        case "DONE" -> accepted++;
                    }
                }
                if(totalCnt - noResponse - accepted > accepted * 0.5){
                    log.info("Primary is no more : {}", node.getId());
                    node.setNodeStatus(NodeStatus.CANDIDATE);
                    primaryNode.set(null);

                }
                node.setLastRenewal(curTime);
            } else if (node.getNodeStatus() == NodeStatus.SECONDARY) {
                if (primaryNode.getAcquire() == null) {
                    log.info("No primary detected, Node : {} is going to candidate mode", node.getId());
                    node.setNodeStatus(NodeStatus.CANDIDATE);
                    node.setLastRenewal(curTime);
                }
            } else {
                int totalCnt = 1;
                int accepted = 1;
                int noResponse = 0;
                for(Node rem : nodeMap.values()){
                    if(rem == node || rem.getNodeStatus() == NodeStatus.DEAD){
                        continue;
                    }
                    semaphore.acquire();
                    node.getSemaphore().acquire();
                    String ans = rem.inboundRequest(node.getId(), Command.ELECT);
                    node.getSemaphore().release();
                    semaphore.release();
                    log.info("Inbound ELECT sent from : {} to : {} => {}", node.getId(), rem.getId(), ans);
                    totalCnt++;
                    switch (ans) {
                        case "UNAVAILABLE" -> noResponse++;
                        case "DONE" -> accepted++;
                    }
                }
                if(totalCnt - noResponse - accepted > accepted * 0.5){
                    log.info("Node : {} is not accepted as primary", node.getId());
                    node.setNodeStatus(NodeStatus.SECONDARY);

                } else {
                    node.setNodeStatus(NodeStatus.PRIMARY);
                    log.info("Node : {} is ACCEPTED as primary", node.getId());
                    node.setCurrentPrimary(node.getId());
                    primaryNode.setRelease(node);
                }
                node.setLastRenewal(curTime);
            }
        }

    }

    public void suspendNode(String id) {
        Node n = nodeMap.get(id);
        if(primaryNode.getAcquire() == n){
            primaryNode.set(null);
        }
        n.inboundRequest("", Command.REMOVE);
        nodeToThread.get(n.getId()).interrupt();
        log.info("Thread stopped");
    }
}
