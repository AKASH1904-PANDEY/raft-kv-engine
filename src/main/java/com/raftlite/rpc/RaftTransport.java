package com.raftlite.rpc;

import com.raftlite.core.ClusterConfig;
import com.raftlite.proto.AppendEntriesRequest;
import com.raftlite.proto.AppendEntriesResponse;
import com.raftlite.proto.RequestVoteRequest;
import com.raftlite.proto.RequestVoteResponse;

import java.io.Closeable;
import java.io.IOException;

/**
 * Abstraction for peer-to-peer Raft consensus RPCs.
 *
 * <p>Decouples {@code com.raftlite.core} from gRPC transport details.
 */
public interface RaftTransport extends Closeable {

    RequestVoteResponse requestVote(
            ClusterConfig.PeerAddress peer,
            RequestVoteRequest request,
            long timeoutMs
    ) throws IOException;

    AppendEntriesResponse appendEntries(
            ClusterConfig.PeerAddress peer,
            AppendEntriesRequest request,
            long timeoutMs
    ) throws IOException;

    @Override
    default void close() {
        // Default no-op for lightweight test implementations.
    }
}
