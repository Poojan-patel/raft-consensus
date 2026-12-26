package org.example.raft.controller;

import lombok.RequiredArgsConstructor;
import org.example.raft.protocol.RaftException;
import org.example.raft.protocol.RaftProtocol.ClientCommand;
import org.example.raft.protocol.RaftProtocol.NodeView;
import org.example.raft.protocol.RaftProtocol.Receipt;
import org.example.raft.service.ClusterEventStream;
import org.example.raft.service.ClusterService;
import org.example.raft.service.ClusterTelemetry.Snapshot;
import org.springframework.http.CacheControl;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.util.List;

@RestController
@RequestMapping("/cluster")
@RequiredArgsConstructor
public class ClusterController {

    private final ClusterService service;
    private final ClusterEventStream events;

    @GetMapping("/status")
    public String getStatus() {
        return String.valueOf(service.isClusterUp());
    }

    @GetMapping("/telemetry")
    public ResponseEntity<Snapshot> getTelemetry(@RequestParam(name = "epoch", required = false) String epoch,
                                                @RequestParam(name = "after", defaultValue = "0") long after) {
        return ResponseEntity.ok().cacheControl(CacheControl.noStore()).body(service.getTelemetry(epoch, after));
    }

    @GetMapping(value = "/events", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public ResponseEntity<SseEmitter> stream(@RequestHeader(name = "Last-Event-ID", required = false) String lastEventId) {
        return ResponseEntity.ok().cacheControl(CacheControl.noStore()).body(events.open(lastEventId));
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

    @PutMapping("/node/suspend/{id}")
    public String suspendNode(@PathVariable("id") String id) {
        service.suspendNode(id);
        return "DONE";
    }

    @PutMapping("/node/activate/{id}")
    public String activateNode(@PathVariable("id") String id) {
        service.activateNode(id);
        return "DONE";
    }

    @DeleteMapping("/node/{id}")
    public ResponseEntity<Void> removeNode(@PathVariable("id") String id) {
        service.removeNode(id);
        return ResponseEntity.noContent().build();
    }

    @GetMapping("/node/leader")
    public String getCurrentLeader() {
        return service.getPrimaryNode();
    }

    @GetMapping("/node/{id}")
    public NodeView getNode(@PathVariable("id") String id) {
        return service.getNode(id);
    }

    @PostMapping("/command")
    public Receipt submit(@RequestBody ClientCommand command) {
        return service.submit(command);
    }

    @ExceptionHandler(RaftException.class)
    public ResponseEntity<ProblemDetail> handleRaftException(RaftException exception) {
        HttpStatus status = switch (exception.reason()) {
            case NOT_LEADER, UNAVAILABLE -> HttpStatus.SERVICE_UNAVAILABLE;
            case CONFLICT -> HttpStatus.CONFLICT;
            case INVALID_REQUEST -> HttpStatus.BAD_REQUEST;
            case NOT_FOUND -> HttpStatus.NOT_FOUND;
        };
        return ResponseEntity.status(status).body(ProblemDetail.forStatusAndDetail(status, exception.getMessage()));
    }
}
