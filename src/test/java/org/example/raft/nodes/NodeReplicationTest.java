package org.example.raft.nodes;

import org.example.raft.protocol.RaftProtocol.AppendEntries;
import org.example.raft.protocol.RaftProtocol.AppendResponse;
import org.example.raft.protocol.RaftProtocol.ClientCommand;
import org.example.raft.protocol.RaftProtocol.Entry;
import org.example.raft.protocol.RaftProtocol.Membership;
import org.example.raft.protocol.RaftProtocol.Message;
import org.example.raft.storage.RaftStore;
import org.example.raft.storage.RaftStore.PersistentState;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class NodeReplicationTest {
    @Test
    void staleHeartbeatCannotReplaceTheKnownLeaderOrRewindCommit() throws InterruptedException {
        PersistentState initial = new PersistentState(5, "leader", List.of(Entry.noOp(5)), 1);
        MemoryStore store = new MemoryStore(initial);
        BlockingQueue<Reply> replies = new LinkedBlockingQueue<>();

        try (Node node = learner(store, replies)) {
            node.start();
            assertTrue(node.receive("leader", new AppendEntries(5, 1, 5, List.of(), 1, 1)));
            assertEquals(new Reply("leader", new AppendResponse(5, 1, true, 1, 0), initial), take(replies));

            assertTrue(node.receive("old-leader", new AppendEntries(4, 0, 0, List.of(), 0, 2)));
            Reply reply = take(replies);
            AppendResponse rejected = assertInstanceOf(AppendResponse.class, reply.message());
            assertEquals("old-leader", reply.recipient());
            assertEquals(2, rejected.requestId());
            assertEquals(5, rejected.term());
            assertFalse(rejected.success());
            assertEquals(initial, reply.savedState());
            assertEquals("leader", node.view().leaderId());
        }
    }

    @Test
    void repairsAnUncommittedSuffixAndPersistsItBeforeAcknowledging() throws InterruptedException {
        Entry committed = Entry.noOp(1);
        Entry superseded = Entry.command(2, new ClientCommand("previous", "uncommitted"));
        PersistentState initial = new PersistentState(4, null, List.of(committed, superseded, Entry.noOp(2)), 1);
        MemoryStore store = new MemoryStore(initial);
        BlockingQueue<Reply> replies = new LinkedBlockingQueue<>();

        try (Node node = learner(store, replies)) {
            node.start();
            assertTrue(node.receive("leader", new AppendEntries(4, 3, 3, List.of(), 1, 1)));
            Reply mismatch = take(replies);
            AppendResponse rejected = assertInstanceOf(AppendResponse.class, mismatch.message());
            assertFalse(rejected.success());
            assertEquals(2, rejected.conflictIndex());
            assertEquals(initial, mismatch.savedState());

            Entry replacement = Entry.command(4, new ClientCommand("replacement", "committed"));
            assertTrue(node.receive("leader", new AppendEntries(4, 1, 1, List.of(replacement), 3, 2)));
            PersistentState repaired = new PersistentState(4, null, List.of(committed, replacement), 2);
            assertEquals(new Reply("leader", new AppendResponse(4, 2, true, 2, 0), repaired), take(replies));
        }
    }

    private static Node learner(MemoryStore store, BlockingQueue<Reply> replies) {
        // A nonvoter processes replication without running an election timer.
        return new Node("learner", Membership.stable(Set.of("leader", "old-leader")), store,
                (recipient, message) -> replies.add(new Reply(recipient, message, store.load())));
    }

    private static Reply take(BlockingQueue<Reply> replies) throws InterruptedException {
        Reply reply = replies.poll(5, TimeUnit.SECONDS);
        assertNotNull(reply, "No replication response");
        return reply;
    }

    private record Reply(String recipient, Message message, PersistentState savedState) {
    }

    private static final class MemoryStore implements RaftStore {
        private volatile PersistentState state;

        private MemoryStore(PersistentState state) {
            this.state = state;
        }

        @Override
        public PersistentState load() {
            return state;
        }

        @Override
        public void save(PersistentState state) {
            this.state = state;
        }
    }
}
