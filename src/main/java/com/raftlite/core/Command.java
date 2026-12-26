package com.raftlite.core;

import com.raftlite.proto.CommandProto;
import com.raftlite.proto.CommandType;

import java.util.Objects;

/**
 * Immutable state-machine command stored inside a Raft {@link LogEntry}.
 */
public record Command(Type type, String key, String value, String requestId) {

    public enum Type {
        PUT,
        DELETE,
        NOOP
    }

    public Command {
        Objects.requireNonNull(type, "type must not be null");
        requestId = (requestId == null) ? "" : requestId;
        switch (type) {
            case PUT -> {
                if (key == null || key.isBlank()) {
                    throw new IllegalArgumentException("PUT command requires a non-blank key");
                }
                Objects.requireNonNull(value, "PUT command requires a non-null value");
            }
            case DELETE -> {
                if (key == null || key.isBlank()) {
                    throw new IllegalArgumentException("DELETE command requires a non-blank key");
                }
                value = "";
            }
            case NOOP -> {
                key = "";
                value = "";
            }
        }
    }

    public static Command put(String key, String value) {
        return new Command(Type.PUT, key, value, "");
    }

    public static Command put(String key, String value, String requestId) {
        return new Command(Type.PUT, key, value, requestId);
    }

    public static Command delete(String key) {
        return new Command(Type.DELETE, key, "", "");
    }

    public static Command delete(String key, String requestId) {
        return new Command(Type.DELETE, key, "", requestId);
    }

    public static Command noop() {
        return new Command(Type.NOOP, "", "", "");
    }

    public CommandProto toProto() {
        CommandType protoType = switch (type) {
            case PUT -> CommandType.PUT;
            case DELETE -> CommandType.DELETE;
            case NOOP -> CommandType.NOOP;
        };
        return CommandProto.newBuilder()
                .setType(protoType)
                .setKey(key)
                .setValue(value)
                .setRequestId(requestId)
                .build();
    }

    public static Command fromProto(CommandProto proto) {
        Objects.requireNonNull(proto, "proto must not be null");
        Type type = switch (proto.getType()) {
            case PUT -> Type.PUT;
            case DELETE -> Type.DELETE;
            case NOOP -> Type.NOOP;
            case UNRECOGNIZED -> throw new IllegalArgumentException(
                    "Unrecognized CommandType: " + proto.getTypeValue());
        };
        return new Command(type, proto.getKey(), proto.getValue(), proto.getRequestId());
    }
}
