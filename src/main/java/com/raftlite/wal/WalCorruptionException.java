package com.raftlite.wal;

import java.io.IOException;

/**
 * Thrown when persistent Raft metadata or a non-trailing WAL record fails integrity checks.
 */
public class WalCorruptionException extends IOException {

    public WalCorruptionException(String message) {
        super(message);
    }

    public WalCorruptionException(String message, Throwable cause) {
        super(message, cause);
    }
}
