package org.example.raft.storage;

import org.example.raft.protocol.RaftProtocol.ClientCommand;
import org.example.raft.protocol.RaftProtocol.Entry;
import org.example.raft.protocol.RaftProtocol.Membership;
import org.example.raft.storage.RaftStore.PersistentState;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class FileRaftStoreTest {
    @TempDir
    Path directory;

    @Test
    void loadsAnEmptyStateBeforeTheFirstWrite() {
        assertEquals(PersistentState.empty(), new FileRaftStore(directory.resolve("node")).load());
    }

    @Test
    void rejectsMissingStateWhenReopeningAnInitializedNode() throws IOException {
        new FileRaftStore(directory).save(PersistentState.empty());
        FileRaftStore recovered = new FileRaftStore(directory, true);
        assertEquals(PersistentState.empty(), recovered.load());

        Files.delete(directory.resolve("state.bin"));

        assertThrows(IllegalStateException.class, recovered::load);
    }

    @Test
    void recoversTermVoteUncommittedEntriesAndMembershipAfterReopening() {
        Path nodeDirectory = directory.resolve("cluster").resolve("node");
        FileRaftStore store = new FileRaftStore(nodeDirectory);
        Membership joint = new Membership(Set.of("one", "two"), Set.of("one", "two", "three"));
        String largePayload = ("é𝄞" + (char) 0).repeat(30_000);
        List<Entry> log = List.of(
                Entry.noOp(1),
                Entry.command(1, new ClientCommand("request", largePayload)),
                Entry.membership(2, joint),
                Entry.membership(2, Membership.stable(joint.newVoters()))
        );
        PersistentState state = new PersistentState(3, "two", log, 3);

        store.save(state);
        assertEquals(state, new FileRaftStore(nodeDirectory).load());

        PersistentState replacement = new PersistentState(4, null, log, 4);
        store.save(replacement);
        assertEquals(replacement, new FileRaftStore(nodeDirectory).load());
    }

    @Test
    void ignoresAStagingFileLeftByAnInterruptedWrite() throws IOException {
        FileRaftStore store = new FileRaftStore(directory);
        PersistentState state = new PersistentState(3, "one", List.of(), 0);
        store.save(state);
        Files.writeString(directory.resolve("state-incomplete.tmp"), "unfinished");

        assertEquals(state, new FileRaftStore(directory).load());
    }

    @Test
    void rejectsCorruptStateInsteadOfForgettingItsVote() throws IOException {
        FileRaftStore store = new FileRaftStore(directory);
        store.save(new PersistentState(3, "one", List.of(), 0));
        Path stateFile = directory.resolve("state.bin");
        byte[] corruptState = Files.readAllBytes(stateFile);
        corruptState[15] ^= 1; // Change the term while leaving the file structure intact.
        Files.write(stateFile, corruptState);

        assertThrows(IllegalStateException.class, store::load);
    }

    @Test
    void rejectsOutOfRangeCommitIndexAndLogTerms() {
        assertThrows(IllegalArgumentException.class,
                () -> new PersistentState(1, null, List.of(), 1));
        assertThrows(IllegalArgumentException.class,
                () -> new PersistentState(2, null, List.of(Entry.noOp(2), Entry.noOp(1)), 0));
        assertThrows(IllegalArgumentException.class,
                () -> new PersistentState(1, null, List.of(Entry.noOp(2)), 0));
    }
}
