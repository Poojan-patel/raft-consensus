package org.example.raft.protocol;

import org.example.raft.enums.NodeStatus;

import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.function.Predicate;

public final class RaftProtocol {
    private RaftProtocol() {
    }

    public record ClientCommand(String requestId, String payload) {
        public ClientCommand {
            Objects.requireNonNull(requestId, "requestId");
            Objects.requireNonNull(payload, "payload");
        }
    }

    public record Receipt(String requestId, String payload, long index, long term) {
    }

    public record Membership(Set<String> oldVoters, Set<String> newVoters) {
        public Membership {
            oldVoters = Set.copyOf(oldVoters);
            newVoters = Set.copyOf(newVoters);
            if (oldVoters.isEmpty() && !newVoters.isEmpty()) {
                throw new IllegalArgumentException("Joint membership requires an old configuration");
            }
        }

        public static Membership stable(Set<String> voters) {
            return new Membership(voters, Set.of());
        }

        public boolean joint() {
            return !newVoters.isEmpty();
        }

        public Set<String> voters() {
            if (!joint()) {
                return oldVoters;
            }
            Set<String> voters = new HashSet<>(oldVoters);
            voters.addAll(newVoters);
            return Set.copyOf(voters);
        }

        public boolean hasQuorum(Predicate<String> acknowledged) {
            return hasMajority(oldVoters, acknowledged)
                    && (!joint() || hasMajority(newVoters, acknowledged));
        }

        private static boolean hasMajority(Set<String> voters, Predicate<String> acknowledged) {
            long votes = voters.stream().filter(acknowledged).count();
            return votes > voters.size() / 2;
        }
    }

    public enum EntryType {
        NO_OP,
        COMMAND,
        MEMBERSHIP
    }

    public record Entry(long term, EntryType type, ClientCommand command, Membership membership) {
        public Entry {
            Objects.requireNonNull(type, "type");
            if (term < 0) {
                throw new IllegalArgumentException("Entry term cannot be negative");
            }
            if ((type == EntryType.COMMAND) != (command != null)
                    || (type == EntryType.MEMBERSHIP) != (membership != null)) {
                throw new IllegalArgumentException("Entry data does not match its type");
            }
        }

        public static Entry noOp(long term) {
            return new Entry(term, EntryType.NO_OP, null, null);
        }

        public static Entry command(long term, ClientCommand command) {
            return new Entry(term, EntryType.COMMAND, command, null);
        }

        public static Entry membership(long term, Membership membership) {
            return new Entry(term, EntryType.MEMBERSHIP, null, membership);
        }
    }

    public sealed interface Message {
        long term();
    }

    public record RequestVote(long term, long lastLogIndex, long lastLogTerm) implements Message {
    }

    public record VoteResponse(long term, boolean granted) implements Message {
    }

    public record AppendEntries(
            long term,
            long prevLogIndex,
            long prevLogTerm,
            List<Entry> entries,
            long leaderCommit,
            long requestId
    ) implements Message {
        public AppendEntries {
            entries = List.copyOf(entries);
        }
    }

    public record AppendResponse(
            long term,
            long requestId,
            boolean success,
            long matchIndex,
            long conflictIndex
    ) implements Message {
    }

    public record NodeView(
            String id,
            NodeStatus status,
            long term,
            String leaderId,
            long commitIndex,
            Membership membership,
            Membership committedMembership
    ) {
    }
}
