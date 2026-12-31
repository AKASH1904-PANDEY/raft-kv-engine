package com.raftlite.core;

/**
 * Outcome of submitting a write command ({@code PUT}, {@code DELETE}, {@code CAS}, or {@code INCR})
 * to a {@link RaftNode}.
 */
public record ClientWriteResult(
        boolean success,
        String error,
        String leaderHint,
        long commitIndex,
        long term,
        boolean conditionMatched,
        String resultValue
) {
    public ClientWriteResult(boolean success, String error, String leaderHint, long commitIndex, long term) {
        this(success, error, leaderHint, commitIndex, term, success, "");
    }

    public static ClientWriteResult ok(String leaderId, long commitIndex, long term) {
        return new ClientWriteResult(true, "", leaderId == null ? "" : leaderId, commitIndex, term, true, "");
    }

    public static ClientWriteResult ok(
            String leaderId,
            long commitIndex,
            long term,
            boolean conditionMatched,
            String resultValue
    ) {
        return new ClientWriteResult(
                true,
                "",
                leaderId == null ? "" : leaderId,
                commitIndex,
                term,
                conditionMatched,
                resultValue == null ? "" : resultValue
        );
    }

    public static ClientWriteResult failure(String error, String leaderHint, long commitIndex, long term) {
        return new ClientWriteResult(
                false,
                error == null ? "Write failed" : error,
                leaderHint == null ? "" : leaderHint,
                commitIndex,
                term,
                false,
                ""
        );
    }
}
