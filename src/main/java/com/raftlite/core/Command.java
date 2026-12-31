package com.raftlite.core;

import com.raftlite.proto.CommandProto;
import com.raftlite.proto.CommandType;

import java.util.Objects;

/**
 * Immutable state-machine command stored inside a Raft {@link LogEntry}.
 */
public record Command(
        Type type,
        String key,
        String value,
        String requestId,
        String expectedValue,
        long delta
) {

    public enum Type {
        PUT,
        DELETE,
        NOOP,
        CAS,
        INCR
    }

    public Command(Type type, String key, String value, String requestId) {
        this(type, key, value, requestId, "", 0L);
    }

    public Command {
        Objects.requireNonNull(type, "type must not be null");
        requestId = (requestId == null) ? "" : requestId;
        expectedValue = (expectedValue == null) ? "" : expectedValue;
        switch (type) {
            case PUT -> {
                if (key == null || key.isBlank()) {
                    throw new IllegalArgumentException("PUT command requires a non-blank key");
                }
                Objects.requireNonNull(value, "PUT command requires a non-null value");
                expectedValue = "";
                delta = 0L;
            }
            case DELETE -> {
                if (key == null || key.isBlank()) {
                    throw new IllegalArgumentException("DELETE command requires a non-blank key");
                }
                value = "";
                expectedValue = "";
                delta = 0L;
            }
            case NOOP -> {
                key = "";
                value = "";
                expectedValue = "";
                delta = 0L;
            }
            case CAS -> {
                if (key == null || key.isBlank()) {
                    throw new IllegalArgumentException("CAS command requires a non-blank key");
                }
                Objects.requireNonNull(value, "CAS command requires a non-null new value");
                delta = 0L;
            }
            case INCR -> {
                if (key == null || key.isBlank()) {
                    throw new IllegalArgumentException("INCR command requires a non-blank key");
                }
                value = "";
                expectedValue = "";
            }
        }
    }

    public static Command put(String key, String value) {
        return new Command(Type.PUT, key, value, "", "", 0L);
    }

    public static Command put(String key, String value, String requestId) {
        return new Command(Type.PUT, key, value, requestId, "", 0L);
    }

    public static Command delete(String key) {
        return new Command(Type.DELETE, key, "", "", "", 0L);
    }

    public static Command delete(String key, String requestId) {
        return new Command(Type.DELETE, key, "", requestId, "", 0L);
    }

    public static Command noop() {
        return new Command(Type.NOOP, "", "", "", "", 0L);
    }

    public static Command cas(String key, String expectedValue, String newValue, String requestId) {
        return new Command(Type.CAS, key, newValue, requestId, expectedValue, 0L);
    }

    public static Command incr(String key, long delta, String requestId) {
        return new Command(Type.INCR, key, "", requestId, "", delta);
    }

    public CommandProto toProto() {
        CommandType protoType = switch (type) {
            case PUT -> CommandType.PUT;
            case DELETE -> CommandType.DELETE;
            case NOOP -> CommandType.NOOP;
            case CAS -> CommandType.CAS;
            case INCR -> CommandType.INCR;
        };
        return CommandProto.newBuilder()
                .setType(protoType)
                .setKey(key)
                .setValue(value)
                .setRequestId(requestId)
                .setExpectedValue(expectedValue)
                .setDelta(delta)
                .build();
    }

    public static Command fromProto(CommandProto proto) {
        Objects.requireNonNull(proto, "proto must not be null");
        Type type = switch (proto.getType()) {
            case PUT -> Type.PUT;
            case DELETE -> Type.DELETE;
            case NOOP -> Type.NOOP;
            case CAS -> Type.CAS;
            case INCR -> Type.INCR;
            case UNRECOGNIZED -> throw new IllegalArgumentException(
                    "Unrecognized CommandType: " + proto.getTypeValue());
        };
        return new Command(
                type,
                proto.getKey(),
                proto.getValue(),
                proto.getRequestId(),
                proto.getExpectedValue(),
                proto.getDelta()
        );
    }
}
