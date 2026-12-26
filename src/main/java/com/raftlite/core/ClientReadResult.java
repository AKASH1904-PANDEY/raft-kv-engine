package com.raftlite.core;

/**
 * Outcome of reading a key from a {@link RaftNode}.
 */
public record ClientReadResult(
        boolean found,
        String value,
        String error,
        String leaderHint,
        long commitIndex,
        long term
) {
    public static ClientReadResult hit(String value, String leaderId, long commitIndex, long term) {
        return new ClientReadResult(true, value, "", leaderId == null ? "" : leaderId, commitIndex, term);
    }

    public static ClientReadResult miss(String leaderId, long commitIndex, long term) {
        return new ClientReadResult(false, "", "", leaderId == null ? "" : leaderId, commitIndex, term);
    }

    public static ClientReadResult failure(String error, String leaderHint, long commitIndex, long term) {
        return new ClientReadResult(
                false,
                "",
                error == null ? "Read failed" : error,
                leaderHint == null ? "" : leaderHint,
                commitIndex,
                term
        );
    }
}
