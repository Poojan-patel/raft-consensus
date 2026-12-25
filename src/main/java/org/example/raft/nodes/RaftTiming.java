package org.example.raft.nodes;

import java.util.concurrent.TimeUnit;

/**
 * Raft needs heartbeatMillis &lt;&lt; electionTimeoutMin, and a randomized election timeout so that
 * nodes rarely time out together and split the vote.
 */
public record RaftTiming(long heartbeatMillis, long electionTimeoutMinMillis, long electionTimeoutMaxMillis) {

    public RaftTiming {
        if (heartbeatMillis <= 0) {
            throw new IllegalArgumentException("heartbeat must be positive");
        }
        if (electionTimeoutMinMillis <= heartbeatMillis) {
            throw new IllegalArgumentException("election timeout must be longer than the heartbeat interval");
        }
        if (electionTimeoutMaxMillis <= electionTimeoutMinMillis) {
            throw new IllegalArgumentException("election timeout needs a range to randomize over (max > min)");
        }
    }

    long heartbeatNanos() {
        return TimeUnit.MILLISECONDS.toNanos(heartbeatMillis);
    }

    long electionTimeoutMinNanos() {
        return TimeUnit.MILLISECONDS.toNanos(electionTimeoutMinMillis);
    }

    long electionTimeoutMaxNanos() {
        return TimeUnit.MILLISECONDS.toNanos(electionTimeoutMaxMillis);
    }
}
