package com.raftlite.kv;

import com.raftlite.core.Command;
import com.raftlite.core.LogEntry;
import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class KvStateMachineTest {

    @Test
    void appliesPutNoopDeleteInStrictOrder() {
        KvStateMachine sm = new KvStateMachine();
        assertEquals(0L, sm.lastApplied());
        assertEquals(0, sm.size());

        assertTrue(sm.apply(new LogEntry(1L, 1L, Command.put("user:1", "alice"))));
        assertTrue(sm.apply(new LogEntry(2L, 1L, Command.noop())));
        assertTrue(sm.apply(new LogEntry(3L, 1L, Command.put("user:2", "bob"))));
        assertTrue(sm.apply(new LogEntry(4L, 2L, Command.delete("user:1"))));

        assertEquals(4L, sm.lastApplied());
        assertEquals(1, sm.size());
        assertEquals(Optional.empty(), sm.get("user:1"));
        assertEquals(Optional.of("bob"), sm.get("user:2"));
    }

    @Test
    void skipsDuplicatesAndRejectsIndexGaps() {
        KvStateMachine sm = new KvStateMachine();
        assertTrue(sm.apply(new LogEntry(1L, 1L, Command.put("k", "v1"))));
        assertTrue(sm.apply(new LogEntry(2L, 1L, Command.put("k", "v2"))));

        // Replaying an older entry must be ignored without reverting state.
        assertFalse(sm.apply(new LogEntry(1L, 1L, Command.put("k", "v1"))));
        assertFalse(sm.apply(new LogEntry(2L, 1L, Command.put("k", "v2"))));
        assertEquals(Optional.of("v2"), sm.get("k"));
        assertEquals(2L, sm.lastApplied());

        // Skipping index 3 must throw immediately.
        assertThrows(IllegalStateException.class,
                () -> sm.apply(new LogEntry(4L, 1L, Command.put("x", "y"))));
    }

    @Test
    void snapshotIsImmutableAndResetClearsState() {
        KvStateMachine sm = new KvStateMachine();
        sm.apply(new LogEntry(1L, 1L, Command.put("k", "v")));

        Map<String, String> snap = sm.snapshot();
        assertEquals(Map.of("k", "v"), snap);
        assertThrows(UnsupportedOperationException.class, () -> snap.put("other", "val"));

        sm.reset();
        assertEquals(0L, sm.lastApplied());
        assertEquals(0, sm.size());
        assertEquals(Optional.empty(), sm.get("k"));
    }
}
