package org.example.raft.storage;

import org.example.raft.protocol.RaftProtocol.Entry;

import java.util.List;

public interface RaftStore {
    PersistentState load();

    void save(PersistentState state);

    record PersistentState(long currentTerm, String votedFor, List<Entry> log, long commitIndex) {
        public PersistentState {
            log = List.copyOf(log);
            if (currentTerm < 0 || commitIndex < 0 || commitIndex > log.size()) {
                throw new IllegalArgumentException("Invalid term or commit index");
            }
            long previousTerm = 0;
            for (Entry entry : log) {
                if (entry.term() < previousTerm || entry.term() > currentTerm) {
                    throw new IllegalArgumentException("Invalid log term");
                }
                previousTerm = entry.term();
            }
        }

        public static PersistentState empty() {
            return new PersistentState(0, null, List.of(), 0);
        }
    }
}
