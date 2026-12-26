package com.raftlite.core;

import java.util.Objects;

/**
 * Durable Raft consensus metadata that must be fsync'd to disk before replying to RPCs (Raft §5.2).
 *
 * <p>Encodes two core safety invariants:
 * <ul>
 *   <li>Monotonic {@code currentTerm}: terms may only advance forward.</li>
 *   <li>At most one vote per term: {@code votedFor} cannot change within the same term.</li>
 * </ul>
 */
public record PersistentMetadata(long currentTerm, String votedFor) {

    public PersistentMetadata {
        if (currentTerm < 0) {
            throw new IllegalArgumentException("currentTerm must be >= 0, got: " + currentTerm);
        }
        if (votedFor != null && votedFor.isBlank()) {
            throw new IllegalArgumentException("votedFor must be null or non-blank");
        }
    }

    public static PersistentMetadata initial() {
        return new PersistentMetadata(0L, null);
    }

    /**
     * Advances to a strictly higher term and clears any vote from the prior term.
     */
    public PersistentMetadata forNewTerm(long newTerm) {
        if (newTerm <= currentTerm) {
            throw new IllegalArgumentException(
                    "Term must increase monotonically: current=" + currentTerm + ", requested=" + newTerm);
        }
        return new PersistentMetadata(newTerm, null);
    }

    /**
     * Records a vote for {@code candidateId} in the current term, enforcing one vote per term.
     */
    public PersistentMetadata withVote(String candidateId) {
        if (candidateId == null || candidateId.isBlank()) {
            throw new IllegalArgumentException("candidateId must be non-blank");
        }
        if (votedFor != null && !Objects.equals(votedFor, candidateId)) {
            throw new IllegalStateException(
                    "Already voted for '" + votedFor + "' in term " + currentTerm
                            + "; cannot change vote to '" + candidateId + "'");
        }
        return new PersistentMetadata(currentTerm, candidateId);
    }

    public boolean canVoteFor(String candidateId) {
        return votedFor == null || Objects.equals(votedFor, candidateId);
    }
}
