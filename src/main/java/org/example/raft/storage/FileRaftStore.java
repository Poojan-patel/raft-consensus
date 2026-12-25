package org.example.raft.storage;

import org.example.raft.protocol.RaftProtocol.ClientCommand;
import org.example.raft.protocol.RaftProtocol.Entry;
import org.example.raft.protocol.RaftProtocol.Membership;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.channels.Channels;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.zip.CRC32;
import java.util.zip.CheckedInputStream;
import java.util.zip.CheckedOutputStream;

import static java.nio.file.StandardCopyOption.ATOMIC_MOVE;
import static java.nio.file.StandardCopyOption.REPLACE_EXISTING;
import static java.nio.file.StandardOpenOption.READ;
import static java.nio.file.StandardOpenOption.WRITE;

public final class FileRaftStore implements RaftStore {
    private static final int MAGIC = 0x52414654; // RAFT
    private static final int VERSION = 1;
    private static final int NO_OP = 0;
    private static final int COMMAND = 1;
    private static final int MEMBERSHIP = 2;

    private final Path directory;
    private final Path stateFile;
    private final boolean requireExisting;

    public FileRaftStore(Path directory) {
        this(directory, false);
    }

    public FileRaftStore(Path directory, boolean requireExisting) {
        this.directory = directory.toAbsolutePath().normalize();
        this.stateFile = this.directory.resolve("state.bin");
        this.requireExisting = requireExisting;
    }

    @Override
    public PersistentState load() {
        try {
            return readState();
        } catch (NoSuchFileException missing) {
            if (requireExisting) {
                throw new IllegalStateException("Missing Raft state at " + stateFile, missing);
            }
            return PersistentState.empty();
        } catch (IOException | IllegalArgumentException failure) {
            throw new IllegalStateException("Cannot read Raft state from " + stateFile, failure);
        }
    }

    @Override
    public void save(PersistentState state) {
        Objects.requireNonNull(state, "state");
        Path temporary = null;
        try {
            createDirectories(directory);
            temporary = Files.createTempFile(directory, "state-", ".tmp");
            writeState(temporary, state);
            Files.move(temporary, stateFile, ATOMIC_MOVE, REPLACE_EXISTING);
            forceDirectory(directory);
        } catch (IOException failure) {
            if (temporary != null) {
                try {
                    Files.deleteIfExists(temporary);
                } catch (IOException cleanupFailure) {
                    failure.addSuppressed(cleanupFailure);
                }
            }
            throw new IllegalStateException("Cannot save Raft state to " + stateFile, failure);
        }
    }

    private PersistentState readState() throws IOException {
        CheckedInputStream checked = new CheckedInputStream(
                new BufferedInputStream(Files.newInputStream(stateFile)), new CRC32());
        try (DataInputStream input = new DataInputStream(checked)) {
            if (input.readInt() != MAGIC || input.readInt() != VERSION) {
                throw new IOException("Unknown Raft state file format");
            }
            long term = input.readLong();
            String votedFor = input.readBoolean() ? readString(input) : null;
            long commitIndex = input.readLong();
            int size = readCount(input);
            List<Entry> log = new ArrayList<>();
            for (int index = 0; index < size; index++) {
                log.add(readEntry(input));
            }
            long checksum = checked.getChecksum().getValue();
            if (input.readLong() != checksum || input.read() != -1) {
                throw new IOException("Raft state file checksum or length mismatch");
            }
            return new PersistentState(term, votedFor, log, commitIndex);
        }
    }

    private static void writeState(Path path, PersistentState state) throws IOException {
        CRC32 checksum = new CRC32();
        try (FileChannel channel = FileChannel.open(path, WRITE);
             DataOutputStream output = new DataOutputStream(new CheckedOutputStream(
                     new BufferedOutputStream(Channels.newOutputStream(channel)), checksum))) {
            output.writeInt(MAGIC);
            output.writeInt(VERSION);
            output.writeLong(state.currentTerm());
            output.writeBoolean(state.votedFor() != null);
            if (state.votedFor() != null) {
                writeString(output, state.votedFor());
            }
            output.writeLong(state.commitIndex());
            output.writeInt(state.log().size());
            for (Entry entry : state.log()) {
                writeEntry(output, entry);
            }
            output.writeLong(checksum.getValue());
            output.flush();
            channel.force(true);
        }
    }

    private static Entry readEntry(DataInputStream input) throws IOException {
        long term = input.readLong();
        return switch (input.readUnsignedByte()) {
            case NO_OP -> Entry.noOp(term);
            case COMMAND -> Entry.command(term, new ClientCommand(readString(input), readString(input)));
            case MEMBERSHIP -> Entry.membership(term, new Membership(readVoters(input), readVoters(input)));
            default -> throw new IOException("Unknown Raft log entry type");
        };
    }

    private static void writeEntry(DataOutputStream output, Entry entry) throws IOException {
        output.writeLong(entry.term());
        switch (entry.type()) {
            case NO_OP -> output.writeByte(NO_OP);
            case COMMAND -> {
                output.writeByte(COMMAND);
                writeString(output, entry.command().requestId());
                writeString(output, entry.command().payload());
            }
            case MEMBERSHIP -> {
                output.writeByte(MEMBERSHIP);
                writeVoters(output, entry.membership().oldVoters());
                writeVoters(output, entry.membership().newVoters());
            }
        }
    }

    private static Set<String> readVoters(DataInputStream input) throws IOException {
        int size = readCount(input);
        Set<String> voters = new HashSet<>();
        for (int index = 0; index < size; index++) {
            if (!voters.add(readString(input))) {
                throw new IOException("Duplicate voter in Raft state");
            }
        }
        return voters;
    }

    private static void writeVoters(DataOutputStream output, Set<String> voters) throws IOException {
        output.writeInt(voters.size());
        for (String voter : voters) {
            writeString(output, voter);
        }
    }

    private static int readCount(DataInputStream input) throws IOException {
        int size = input.readInt();
        if (size < 0) {
            throw new IOException("Negative length in Raft state");
        }
        return size;
    }

    private static String readString(DataInputStream input) throws IOException {
        int length = readCount(input);
        StringBuilder value = new StringBuilder();
        for (int index = 0; index < length; index++) {
            value.append(input.readChar());
        }
        return value.toString();
    }

    private static void writeString(DataOutputStream output, String value) throws IOException {
        output.writeInt(value.length());
        output.writeChars(value);
    }

    private static void createDirectories(Path directory) throws IOException {
        if (Files.isDirectory(directory)) {
            return;
        }
        Path parent = directory.getParent();
        if (parent != null) {
            createDirectories(parent);
        }
        Files.createDirectories(directory);
        if (parent != null) {
            forceDirectory(parent);
        }
    }

    private static void forceDirectory(Path directory) throws IOException {
        try (FileChannel channel = FileChannel.open(directory, READ)) {
            channel.force(true);
        }
    }
}
