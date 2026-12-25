package org.example.raft.controller;

import lombok.RequiredArgsConstructor;
import org.example.raft.nodes.NodeView;
import org.example.raft.protocol.Command;
import org.example.raft.protocol.Receipt;
import org.example.raft.service.ClusterException;
import org.example.raft.service.ClusterService;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

@RestController
@RequestMapping("/cluster")
@RequiredArgsConstructor
public class ClusterController {

    private final ClusterService service;

    @GetMapping("/status")
    public String getStatus() {
        return String.valueOf(service.isClusterUp());
    }

    @PostMapping
    public String start() {
        service.start();
        return "BOOTING UP";
    }

    @PostMapping("/node")
    public String addNewNode() {
        return service.addNode();
    }

    @GetMapping("/nodes")
    public List<String> getAllLiveNodeIds() {
        return service.getAllLiveNodes();
    }

    @GetMapping("/nodes/details")
    public List<NodeView> getAllNodes() {
        return service.getNodes();
    }

    @GetMapping("/node/leader")
    public ResponseEntity<String> getCurrentLeader() {
        return service.getLeader()
                .map(ResponseEntity::ok)
                .orElseGet(() -> ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE).body("NO_LEADER"));
    }

    @GetMapping("/node/{id}")
    public NodeView getNode(@PathVariable("id") String id) {
        return service.getNode(id);
    }

    @PutMapping("/node/suspend/{id}")
    public String suspendNode(@PathVariable("id") String id) {
        service.suspendNode(id);
        return "DONE";
    }

    @PutMapping("/node/activate/{id}")
    public String activateNode(@PathVariable("id") String id) {
        service.resumeNode(id);
        return "DONE";
    }

    @PutMapping("/node/isolate/{id}")
    public String isolateNode(@PathVariable("id") String id) {
        service.isolateNode(id);
        return "DONE";
    }

    @PutMapping("/node/heal/{id}")
    public String healNode(@PathVariable("id") String id) {
        service.healNode(id);
        return "DONE";
    }

    /** Body: {"op": "SET", "key": "job-42", "value": "worker-3"} or {"op": "DELETE", "key": "job-42"}. */
    @PostMapping("/command")
    public Receipt submit(@RequestBody Command command) {
        return service.submit(command);
    }

    @ExceptionHandler(ClusterException.class)
    public ResponseEntity<String> handle(ClusterException e) {
        HttpStatus status = switch (e.reason()) {
            case NOT_STARTED -> HttpStatus.CONFLICT;
            case NOT_FOUND -> HttpStatus.NOT_FOUND;
            case BAD_REQUEST -> HttpStatus.BAD_REQUEST;
            case UNAVAILABLE -> HttpStatus.SERVICE_UNAVAILABLE;
            case OUTCOME_UNKNOWN -> HttpStatus.GATEWAY_TIMEOUT;
        };
        return ResponseEntity.status(status).body(e.getMessage());
    }
}
