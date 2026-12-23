package org.example.raft.controller;

import lombok.RequiredArgsConstructor;
import org.example.raft.service.ClusterService;
import org.springframework.web.bind.annotation.*;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

@RestController
@RequestMapping("/cluster")
@RequiredArgsConstructor
public class ClusterController {

    private final ClusterService service;

    @GetMapping("/status")
    public String getStatus(){
        return String.valueOf(service.getIsClusterUp().get());
    }

    @PostMapping
    public String start(){
        service.start();
        return "BOOTING UP";
    }

    @PostMapping("/node")
    public String addNewNode(){
        return service.addNode();
    }

    @GetMapping("/nodes")
    public List<String> getAllLiveNodeIds(){
        return service.getAllLiveNodes();
    }

    @PutMapping("/node/suspend/{id}")
    public String suspendNode(@PathVariable String id){
        service.suspendNode(id);
        return "DONE";
    }

//    @PutMapping("/node/activate/{id}")
//    public String activateNode(@PathVariable String id){
//        return "DONE";
//    }

    @GetMapping("/node/leader")
    public String getCurrentLeader(){
        return service.getPrimaryNode();
    }


}
