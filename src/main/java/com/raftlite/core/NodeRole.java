package com.raftlite.core;

/**
 * The three mutually exclusive Raft server roles (Raft §5.1).
 */
public enum NodeRole {
    FOLLOWER,
    CANDIDATE,
    LEADER
}
