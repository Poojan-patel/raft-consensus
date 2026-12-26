package org.example.raft;

import com.jayway.jsonpath.JsonPath;
import org.example.raft.controller.ClusterController;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import java.nio.file.Path;
import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.function.Predicate;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.request;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@Timeout(30)
class RaftApplicationTests {

    @TempDir
    Path dataDirectory;

    @Test
    void exposesClusterLifecycleAndRejectsInvalidRequests() throws Exception {
        try (var application = openApplication()) {
            var mvc = mvc(application);
            mvc.perform(get("/cluster/status"))
                    .andExpect(status().isOk())
                    .andExpect(content().string("false"));
            mvc.perform(get("/cluster/node/leader")).andExpect(status().isServiceUnavailable());
            mvc.perform(post("/cluster/node")).andExpect(status().isServiceUnavailable());
            mvc.perform(command("before-start", "set mode")).andExpect(status().isServiceUnavailable());

            start(mvc);
            String leader = awaitLeader(mvc, null);
            mvc.perform(get("/cluster/status"))
                    .andExpect(status().isOk())
                    .andExpect(content().string("true"));
            mvc.perform(get("/cluster/node/{id}", leader)).andExpect(status().isOk());
            assertEquals(3, liveNodes(mvc).size());

            mvc.perform(post("/cluster/command").contentType(MediaType.APPLICATION_JSON).content("{"))
                    .andExpect(status().isBadRequest());
            mvc.perform(command("", "set mode")).andExpect(status().isBadRequest());
            mvc.perform(get("/cluster/node/unknown")).andExpect(status().isNotFound());
            mvc.perform(put("/cluster/node/suspend/unknown")).andExpect(status().isNotFound());
            mvc.perform(put("/cluster/node/activate/unknown")).andExpect(status().isNotFound());
            mvc.perform(delete("/cluster/node/unknown")).andExpect(status().isNotFound());
        }
    }

    @Test
    void telemetryReportsPeerDeliveryAndTracksVoterAvailability() throws Exception {
        try (var application = openApplication()) {
            var mvc = mvc(application);
            String initial = mvc.perform(get("/cluster/telemetry"))
                    .andExpect(status().isOk())
                    .andExpect(header().string("Cache-Control", "no-store"))
                    .andExpect(jsonPath("$.started").value(false))
                    .andExpect(jsonPath("$.nodes").isEmpty())
                    .andReturn().getResponse().getContentAsString();
            String epoch = JsonPath.read(initial, "$.traffic.epoch");
            mvc.perform(get("/cluster/telemetry").param("after", "-1")).andExpect(status().isBadRequest());

            start(mvc);
            String leader = awaitLeader(mvc, null);
            String elected = mvc.perform(get("/cluster/telemetry").param("epoch", epoch))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.leaderId").value(leader))
                    .andExpect(jsonPath("$.quorum.online").value(3))
                    .andExpect(jsonPath("$.quorum.required").value(2))
                    .andReturn().getResponse().getContentAsString();
            List<String> delivered = JsonPath.read(elected, "$.traffic.messages[?(@.delivered == true)].kind");
            assertTrue(delivered.contains("REQUEST_VOTE"));

            String added = mvc.perform(post("/cluster/node"))
                    .andExpect(status().isOk())
                    .andReturn().getResponse().getContentAsString();
            mvc.perform(get("/cluster/telemetry"))
                    .andExpect(jsonPath("$.nodes.length()").value(4))
                    .andExpect(jsonPath("$.nodes[3].id").value(added))
                    .andExpect(jsonPath("$.nodes[3].joining").value(false))
                    .andExpect(jsonPath("$.quorum.required").value(3));

            suspend(mvc, added);
            mvc.perform(get("/cluster/telemetry"))
                    .andExpect(jsonPath("$.quorum.total").value(4))
                    .andExpect(jsonPath("$.quorum.online").value(3))
                    .andExpect(jsonPath("$.nodes[3].status").value("STOPPED"))
                    .andExpect(jsonPath("$.nodes[3].online").value(false));
        }
    }

    @Test
    void streamsHealthAndPeerMessagesAndReplaysAfterReconnect() throws Exception {
        try (var application = openApplication()) {
            var mvc = mvc(application);
            var live = mvc.perform(get("/cluster/events"))
                    .andExpect(status().isOk())
                    .andExpect(request().asyncStarted())
                    .andExpect(content().contentTypeCompatibleWith(MediaType.TEXT_EVENT_STREAM))
                    .andReturn();
            String initial = awaitStream(live.getResponse(),
                    body -> body.contains("event:health") && body.contains("\"started\":false") && body.contains("id:"));
            String lastEventId = initial.lines().filter(line -> line.startsWith("id:"))
                    .findFirst().orElseThrow().substring(3);

            start(mvc);
            String leader = awaitLeader(mvc, null);
            awaitStream(live.getResponse(), body -> body.contains("\"leaderId\":\"" + leader + "\"")
                    && body.contains("\"kind\":\"REQUEST_VOTE\""));

            var resumed = mvc.perform(get("/cluster/events").header("Last-Event-ID", lastEventId))
                    .andExpect(status().isOk())
                    .andExpect(request().asyncStarted())
                    .andReturn();
            awaitStream(resumed.getResponse(), body -> body.contains("event:traffic")
                    && body.contains("\"kind\":\"REQUEST_VOTE\""));
        }
    }

    @Test
    void failsOverWithTwoVotersAndRequiresAQuorumToCommit() throws Exception {
        try (var application = openApplication()) {
            var mvc = mvc(application);
            start(mvc);
            String firstLeader = awaitLeader(mvc, null);
            long firstIndex = commit(mvc, "first", "set mode");

            suspend(mvc, firstLeader);
            assertEquals(2, liveNodes(mvc).size());
            String secondLeader = awaitLeader(mvc, firstLeader);
            assertEquals(firstIndex, commit(mvc, "first", "set mode"));
            mvc.perform(command("first", "change mode")).andExpect(status().isConflict());
            long secondIndex = commit(mvc, "second", "change mode");
            assertTrue(secondIndex > firstIndex);

            suspend(mvc, secondLeader);
            assertEquals(1, liveNodes(mvc).size());
            mvc.perform(command("third", "reset mode")).andExpect(status().isServiceUnavailable());
            mvc.perform(get("/cluster/node/leader")).andExpect(status().isServiceUnavailable());

            activate(mvc, firstLeader);
            awaitLeader(mvc, null);
            assertTrue(commit(mvc, "third", "reset mode") > secondIndex);
        }
    }

    @Test
    void recoversMembershipAndCommittedRequestAfterRestart() throws Exception {
        Set<Thread> existingWorkers = raftWorkers();
        Set<Thread> clusterWorkers;
        Set<String> expectedLiveNodes;
        String suspended;
        String removed;
        long committedIndex;
        try (var application = openApplication()) {
            var mvc = mvc(application);
            start(mvc);
            awaitLeader(mvc, null);
            Set<String> original = liveNodes(mvc);
            String added = mvc.perform(post("/cluster/node"))
                    .andExpect(status().isOk())
                    .andReturn().getResponse().getContentAsString();
            assertFalse(original.contains(added));
            assertEquals(4, liveNodes(mvc).size());

            clusterWorkers = raftWorkers();
            clusterWorkers.removeAll(existingWorkers);
            assertEquals(4, clusterWorkers.size());

            removed = awaitLeader(mvc, null);
            mvc.perform(delete("/cluster/node/{id}", removed)).andExpect(status().isNoContent());
            Set<String> remaining = liveNodes(mvc);
            assertEquals(3, remaining.size());
            assertFalse(remaining.contains(removed));
            mvc.perform(put("/cluster/node/activate/{id}", removed)).andExpect(status().isConflict());

            String leader = awaitLeader(mvc, removed);
            suspended = remaining.stream().filter(id -> !id.equals(leader)).findFirst().orElseThrow();
            suspend(mvc, suspended);
            awaitLeader(mvc, suspended);
            expectedLiveNodes = liveNodes(mvc);
            assertEquals(2, expectedLiveNodes.size());
            committedIndex = commit(mvc, "recover", "set mode");
        }
        assertTrue(clusterWorkers.stream().noneMatch(Thread::isAlive), "node workers survived application shutdown");

        try (var restarted = openApplication()) {
            var mvc = mvc(restarted);
            start(mvc);
            awaitLeader(mvc, null);
            assertEquals(expectedLiveNodes, liveNodes(mvc));
            assertEquals(committedIndex, commit(mvc, "recover", "set mode"));
            mvc.perform(command("recover", "change mode")).andExpect(status().isConflict());
            mvc.perform(put("/cluster/node/activate/{id}", removed)).andExpect(status().isConflict());
            activate(mvc, suspended);
            Set<String> resumed = new HashSet<>(expectedLiveNodes);
            resumed.add(suspended);
            awaitLiveNodes(mvc, resumed);
        }
    }

    private ConfigurableApplicationContext openApplication() {
        return new SpringApplicationBuilder(RaftApplication.class)
                .web(WebApplicationType.NONE)
                .run("--raft.data-dir=" + dataDirectory, "--raft.initial-voters=3", "--spring.main.banner-mode=off");
    }

    private static MockMvc mvc(ConfigurableApplicationContext application) {
        return MockMvcBuilders.standaloneSetup(application.getBean(ClusterController.class)).build();
    }

    private static String awaitStream(MockHttpServletResponse response, Predicate<String> received) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(8).toNanos();
        do {
            String body = response.getContentAsString();
            if (received.test(body)) {
                return body;
            }
            Thread.sleep(20);
        } while (System.nanoTime() < deadline);
        return fail("Expected event did not reach the open stream");
    }

    private static void start(MockMvc mvc) throws Exception {
        mvc.perform(post("/cluster")).andExpect(status().isOk());
    }

    private static void suspend(MockMvc mvc, String id) throws Exception {
        mvc.perform(put("/cluster/node/suspend/{id}", id)).andExpect(status().isOk());
    }

    private static void activate(MockMvc mvc, String id) throws Exception {
        mvc.perform(put("/cluster/node/activate/{id}", id)).andExpect(status().isOk());
    }

    private static Set<String> liveNodes(MockMvc mvc) throws Exception {
        String body = mvc.perform(get("/cluster/nodes"))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();
        List<String> ids = JsonPath.read(body, "$");
        return Set.copyOf(ids);
    }

    private static void awaitLiveNodes(MockMvc mvc, Set<String> expected) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(3).toNanos();
        Set<String> actual;
        do {
            actual = liveNodes(mvc);
            if (expected.equals(actual)) {
                return;
            }
            Thread.sleep(20);
        } while (System.nanoTime() < deadline);
        assertEquals(expected, actual);
    }

    private static String awaitLeader(MockMvc mvc, String previousLeader) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(8).toNanos();
        do {
            MockHttpServletResponse response = mvc.perform(get("/cluster/node/leader")).andReturn().getResponse();
            if (response.getStatus() == HttpStatus.OK.value()) {
                String leader = response.getContentAsString();
                if (!leader.equals(previousLeader)) {
                    return leader;
                }
            } else {
                assertEquals(HttpStatus.SERVICE_UNAVAILABLE.value(), response.getStatus());
            }
            Thread.sleep(20);
        } while (System.nanoTime() < deadline);
        return fail("No leader elected within the deadline");
    }

    private static MockHttpServletRequestBuilder command(String requestId, String payload) {
        return post("/cluster/command").contentType(MediaType.APPLICATION_JSON)
                .content("""
                        {"requestId":"%s","payload":"%s"}
                        """.formatted(requestId, payload));
    }

    private static long commit(MockMvc mvc, String requestId, String payload) throws Exception {
        String body = mvc.perform(command(requestId, payload))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();
        assertEquals(requestId, JsonPath.<String>read(body, "$.requestId"));
        assertEquals(payload, JsonPath.<String>read(body, "$.payload"));
        Number index = JsonPath.read(body, "$.index");
        return index.longValue();
    }

    private static Set<Thread> raftWorkers() {
        return Thread.getAllStackTraces().keySet().stream()
                .filter(thread -> thread.getName().startsWith("raft-node-"))
                .collect(Collectors.toCollection(HashSet::new));
    }

}
