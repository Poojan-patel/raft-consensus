package org.example.raft.controller;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.context.WebApplicationContext;

import static org.hamcrest.Matchers.containsString;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest(properties = {
        "raft.heartbeat-ms=20",
        "raft.election-timeout-min-ms=100",
        "raft.election-timeout-max-ms=200"
})
class ClusterControllerTest {

    @Autowired
    private WebApplicationContext context;

    private MockMvc mvc;

    @BeforeEach
    void setUp() {
        mvc = MockMvcBuilders.webAppContextSetup(context).build();
    }

    @Test
    void clusterLifecycleOverHttp() throws Exception {
        mvc.perform(post("/cluster/node")).andExpect(status().isConflict()); // not started yet
        mvc.perform(get("/cluster/node/leader")).andExpect(status().isServiceUnavailable());

        mvc.perform(post("/cluster")).andExpect(status().isOk());
        for (int i = 0; i < 3; i++) {
            mvc.perform(post("/cluster/node")).andExpect(status().isOk());
        }
        mvc.perform(get("/cluster/nodes")).andExpect(jsonPath("$.length()").value(3));

        String leader = mvc.perform(post("/cluster/command")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"op\":\"SET\",\"key\":\"job-42\",\"value\":\"worker-3\"}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.index").isNumber())
                .andReturn().getResponse().getContentAsString()
                .replaceAll(".*\"leaderId\":\"([^\"]+)\".*", "$1");

        mvc.perform(get("/cluster/node/" + leader))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("LEADER"))
                .andExpect(jsonPath("$.state.job-42").value("worker-3"));
        mvc.perform(get("/cluster/node/leader")).andExpect(status().isOk());

        mvc.perform(post("/cluster/command")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"op\":\"SET\",\"key\":\"no-value\"}"))
                .andExpect(status().isBadRequest())
                .andExpect(org.springframework.test.web.servlet.result.MockMvcResultMatchers.content()
                        .string(containsString("SET needs a value")));
        mvc.perform(get("/cluster/node/99")).andExpect(status().isNotFound());
        mvc.perform(put("/cluster/node/suspend/99")).andExpect(status().isNotFound());

        mvc.perform(put("/cluster/node/suspend/" + leader)).andExpect(status().isOk());
        mvc.perform(get("/cluster/nodes")).andExpect(jsonPath("$.length()").value(2));
        mvc.perform(put("/cluster/node/activate/" + leader)).andExpect(status().isOk());
        mvc.perform(get("/cluster/nodes")).andExpect(jsonPath("$.length()").value(3));
    }
}
