package com.raftlite.core;

import com.raftlite.proto.LogEntryProto;

import java.util.Objects;

/**
 * Immutable replicated Raft log entry (1-based indexing; index 0 is the empty-log sentinel).
 */
public record LogEntry(long index, long term, Command command) {

    public LogEntry {
        if (index < 1) {
            throw new IllegalArgumentException("Log entry index must be >= 1, got: " + index);
        }
        if (term < 1) {
            throw new IllegalArgumentException("Log entry term must be >= 1, got: " + term);
        }
        Objects.requireNonNull(command, "command must not be null");
    }

    public LogEntryProto toProto() {
        return LogEntryProto.newBuilder()
                .setIndex(index)
                .setTerm(term)
                .setCommand(command.toProto())
                .build();
    }

    public static LogEntry fromProto(LogEntryProto proto) {
        Objects.requireNonNull(proto, "proto must not be null");
        if (!proto.hasCommand()) {
            throw new IllegalArgumentException("LogEntryProto at index " + proto.getIndex() + " is missing command");
        }
        return new LogEntry(proto.getIndex(), proto.getTerm(), Command.fromProto(proto.getCommand()));
    }
}
