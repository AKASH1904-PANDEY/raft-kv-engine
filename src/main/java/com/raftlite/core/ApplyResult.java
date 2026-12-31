package com.raftlite.core;

/**
 * Deterministic outcome of applying a {@link LogEntry} to the KV state machine.
 */
public record ApplyResult(
        boolean applied,
        boolean conditionMatched,
        String resultValue,
        boolean duplicate
) {
    public static ApplyResult skipped() {
        return new ApplyResult(false, false, "", false);
    }

    public static ApplyResult ok(String resultValue) {
        return new ApplyResult(true, true, resultValue == null ? "" : resultValue, false);
    }

    public static ApplyResult cas(boolean swapped, String currentOrNewValue) {
        return new ApplyResult(true, swapped, currentOrNewValue == null ? "" : currentOrNewValue, false);
    }

    public ApplyResult asDuplicate() {
        return new ApplyResult(true, conditionMatched, resultValue, true);
    }
}
