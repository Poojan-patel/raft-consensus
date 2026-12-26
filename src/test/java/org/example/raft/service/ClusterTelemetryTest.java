package org.example.raft.service;

import org.example.raft.protocol.RaftProtocol.AppendEntries;
import org.example.raft.protocol.RaftProtocol.VoteResponse;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ClusterTelemetryTest {
    @Test
    void cursorReturnsOnlyNewEventsAndReportsExpiredTraffic() {
        var telemetry = new ClusterTelemetry();
        var initial = telemetry.read(null, 0);
        var heartbeat = new AppendEntries(2, 1, 2, List.of(), 1, 1);
        for (int i = 0; i < 515; i++) {
            telemetry.record("1", "2", heartbeat, true);
        }

        var range = telemetry.read(initial.epoch(), initial.cursor());
        assertEquals(3, range.skipped());
        assertEquals(512, range.messages().size());
        assertEquals(4, range.messages().get(0).sequence());
        assertEquals(515, range.cursor());
        assertEquals(ClusterTelemetry.MessageKind.HEARTBEAT, range.messages().get(0).kind());

        assertTrue(telemetry.read(range.epoch(), range.cursor()).messages().isEmpty());
        assertTrue(telemetry.read("another-process", 0).messages().isEmpty());
        telemetry.record("2", "1", new VoteResponse(3, false), false);
        var next = telemetry.read(range.epoch(), range.cursor());
        assertEquals(1, next.messages().size());
        assertFalse(next.messages().get(0).delivered());
        assertEquals(ClusterTelemetry.MessageKind.VOTE_RESPONSE, next.messages().get(0).kind());
    }
}
