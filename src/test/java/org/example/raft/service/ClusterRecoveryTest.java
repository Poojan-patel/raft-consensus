package org.example.raft.service;

import org.example.raft.protocol.RaftException;
import org.example.raft.protocol.RaftException.Reason;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ClusterRecoveryTest {
    @TempDir
    Path dataDirectory;

    @Test
    void usesPersistedInitialVotersWhenStartupConfigurationChanges() throws Exception {
        try (var initial = new ClusterService(dataDirectory, 3, 3_000)) {
            initial.start();
        }

        try (var restarted = new ClusterService(dataDirectory, 1, 3_000)) {
            restarted.start();
            assertEquals(Set.of("1", "2", "3"), restarted.getNode("1").committedMembership().voters());
            assertEquals(List.of("1", "2", "3"), Files.readAllLines(dataDirectory.resolve("cluster/initial-voters")));
        }
    }

    @Test
    void rejectsASecondLiveOwnerAndAllowsItToRetryAfterShutdown() {
        try (var contender = new ClusterService(dataDirectory, 1, 3_000)) {
            try (var owner = new ClusterService(dataDirectory, 3, 3_000)) {
                owner.start();
                RaftException conflict = assertThrows(RaftException.class, contender::start);
                assertEquals(Reason.CONFLICT, conflict.reason());
                assertFalse(contender.isClusterUp());
            }

            contender.start();
            assertEquals(Set.of("1", "2", "3"), contender.getNode("1").committedMembership().voters());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"initial-voters", "nodes/1/state.bin"})
    void refusesToBootstrapAgainWhenAnInitializedFileIsMissing(String missingFile) throws Exception {
        try (var initial = new ClusterService(dataDirectory, 3, 3_000)) {
            initial.start();
        }

        Path clusterDirectory = dataDirectory.resolve("cluster");
        Path missing = clusterDirectory.resolve(missingFile);
        Path remaining = clusterDirectory.resolve("nodes/2/state.bin");
        byte[] originalState = Files.readAllBytes(remaining);
        Files.delete(missing);

        try (var restarted = new ClusterService(dataDirectory, 1, 3_000)) {
            RaftException unavailable = assertThrows(RaftException.class, restarted::start);
            assertEquals(Reason.UNAVAILABLE, unavailable.reason());
            assertFalse(restarted.isClusterUp());
            assertTrue(restarted.getAllLiveNodes().isEmpty());
            assertTrue(Files.notExists(missing));
            assertArrayEquals(originalState, Files.readAllBytes(remaining));
        }
    }
}
