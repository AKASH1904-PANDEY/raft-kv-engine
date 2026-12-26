package com.raftlite.core;

/**
 * Outcome of submitting a write command ({@code PUT} or {@code DELETE}) to a {@link RaftNode}.
 */
public record ClientWriteResult(
        boolean success,
        String error,
        String leaderHint,
        long commitIndex,
        long term
) {
    public static ClientWriteResult ok(String leaderId, long commitIndex, long term) {
        return new ClientWriteResult(true, "", leaderId == null ? "" : leaderId, commitIndex, term);
    }

    public static ClientWriteResult failure(String error, String leaderHint, long commitIndex, long term) {
        return new ClientWriteResult(
                false,
                error == null ? "Write failed" : error,
                leaderHint == null ? "" : leaderHint,
                commitIndex,
                term
        );
    }
}
