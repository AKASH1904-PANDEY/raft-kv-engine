package com.raftlite.wal;

import com.raftlite.core.Command;
import com.raftlite.core.LogEntry;
import com.raftlite.core.PersistentMetadata;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.RandomAccessFile;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class WalAndMetadataTest {

    @TempDir
    Path tempDir;

    @Test
    void metadataStorePersistsReloadsAndEnforcesRaftInvariants() throws Exception {
        Path metaFile = tempDir.resolve("metadata.state");
        MetadataStore store = new MetadataStore(metaFile);

        assertEquals(PersistentMetadata.initial(), store.load());

        PersistentMetadata term1Vote = PersistentMetadata.initial().forNewTerm(1L).withVote("node-1");
        store.save(term1Vote);

        // Reload from disk in a fresh instance.
        MetadataStore reloaded = new MetadataStore(metaFile);
        assertEquals(term1Vote, reloaded.load());

        // Cannot decrease term or switch vote in the same term.
        assertThrows(IllegalStateException.class, () -> reloaded.save(PersistentMetadata.initial()));
        assertThrows(IllegalStateException.class, () -> reloaded.save(new PersistentMetadata(1L, "node-2")));

        // Advancing term clears previous vote and persists atomically.
        PersistentMetadata term2 = term1Vote.forNewTerm(2L);
        reloaded.save(term2);
        assertEquals(term2, new MetadataStore(metaFile).load());
    }

    @Test
    void metadataStoreDetectsCorruption() throws Exception {
        Path metaFile = tempDir.resolve("metadata.state");
        MetadataStore store = new MetadataStore(metaFile);
        store.save(new PersistentMetadata(3L, "node-2"));

        byte[] bytes = Files.readAllBytes(metaFile);
        bytes[bytes.length - 1] ^= (byte) 0xFF; // Flip a CRC byte.
        Files.write(metaFile, bytes);

        assertThrows(WalCorruptionException.class, () -> new MetadataStore(metaFile));
    }

    @Test
    void walAppendsBatchesReadsAndRecoversAcrossReopen() throws Exception {
        Path walFile = tempDir.resolve("raft.wal");

        LogEntry e1 = new LogEntry(1L, 1L, Command.put("a", "1"));
        LogEntry e2 = new LogEntry(2L, 1L, Command.put("b", "2"));
        LogEntry e3 = new LogEntry(3L, 2L, Command.delete("a"));

        try (WriteAheadLog wal = WriteAheadLog.open(walFile)) {
            assertEquals(0L, wal.lastIndex());
            assertEquals(0L, wal.lastTerm());
            assertEquals(OptionalLong.of(0L), wal.termAt(0L));
            assertEquals(OptionalLong.empty(), wal.termAt(1L));

            wal.append(e1);
            wal.appendAll(List.of(e2, e3));

            assertEquals(3L, wal.lastIndex());
            assertEquals(2L, wal.lastTerm());
            assertEquals(Optional.of(e2), wal.get(2L));
            assertEquals(OptionalLong.of(2L), wal.termAt(3L));
            assertEquals(List.of(e2, e3), wal.readFrom(2L));
            assertEquals(List.of(e2, e3), wal.recentEntries(2));

            // Non-contiguous append must fail fast.
            assertThrows(IllegalArgumentException.class,
                    () -> wal.append(new LogEntry(5L, 2L, Command.noop())));
        }

        // Reopen and verify all entries survived.
        try (WriteAheadLog reopened = WriteAheadLog.open(walFile)) {
            assertEquals(3L, reopened.lastIndex());
            assertEquals(2L, reopened.lastTerm());
            assertEquals(List.of(e1, e2, e3), reopened.readFrom(1L));
        }
    }

    @Test
    void walTruncatesConflictingSuffixAndAllowsReappend() throws Exception {
        Path walFile = tempDir.resolve("raft.wal");

        LogEntry e1 = new LogEntry(1L, 1L, Command.put("k1", "v1"));
        LogEntry e2 = new LogEntry(2L, 1L, Command.put("k2", "stale"));
        LogEntry e3 = new LogEntry(3L, 1L, Command.put("k3", "stale"));
        LogEntry e2New = new LogEntry(2L, 2L, Command.put("k2", "fresh"));

        try (WriteAheadLog wal = WriteAheadLog.open(walFile)) {
            wal.appendAll(List.of(e1, e2, e3));
            wal.truncateFrom(2L);
            assertEquals(1L, wal.lastIndex());
            assertEquals(1L, wal.lastTerm());

            wal.append(e2New);
            assertEquals(2L, wal.lastIndex());
            assertEquals(2L, wal.lastTerm());
            assertEquals(Optional.of(e2New), wal.get(2L));
            assertEquals(Optional.empty(), wal.get(3L));
        }

        try (WriteAheadLog reopened = WriteAheadLog.open(walFile)) {
            assertEquals(List.of(e1, e2New), reopened.readFrom(1L));
        }
    }

    @Test
    void walTruncatesTornTailOnIncompleteWriteOrBadFinalCrc() throws Exception {
        Path walFile = tempDir.resolve("raft.wal");
        LogEntry e1 = new LogEntry(1L, 1L, Command.put("alpha", "1"));
        LogEntry e2 = new LogEntry(2L, 1L, Command.put("beta", "2"));

        long sizeAfterE1;
        try (WriteAheadLog wal = WriteAheadLog.open(walFile)) {
            wal.append(e1);
            sizeAfterE1 = wal.fileSizeBytes();
            wal.append(e2);
        }

        // Case 1: Truncate 3 bytes off the end of entry #2 (partial payload crash).
        long sizeAfterE2 = Files.size(walFile);
        try (RandomAccessFile raf = new RandomAccessFile(walFile.toFile(), "rw")) {
            raf.setLength(sizeAfterE2 - 3);
        }
        try (WriteAheadLog recovered = WriteAheadLog.open(walFile)) {
            assertEquals(1L, recovered.lastIndex());
            assertEquals(List.of(e1), recovered.readFrom(1L));
            assertEquals(sizeAfterE1, recovered.fileSizeBytes());

            // Append again cleanly after recovery.
            recovered.append(e2);
            assertEquals(2L, recovered.lastIndex());
        }

        // Case 2: Flip a byte in the final frame's payload (CRC mismatch at tail).
        try (RandomAccessFile raf = new RandomAccessFile(walFile.toFile(), "rw")) {
            raf.seek(raf.length() - 1);
            int lastByte = raf.read();
            raf.seek(raf.length() - 1);
            raf.write(lastByte ^ 0x5A);
        }
        try (WriteAheadLog recovered = WriteAheadLog.open(walFile)) {
            assertEquals(1L, recovered.lastIndex());
            assertEquals(List.of(e1), recovered.readFrom(1L));
            assertEquals(sizeAfterE1, Files.size(walFile));
        }

        // Case 3: Partial header bytes appended at tail.
        try (RandomAccessFile raf = new RandomAccessFile(walFile.toFile(), "rw")) {
            raf.seek(raf.length());
            raf.write(new byte[]{0x01, 0x02, 0x03});
        }
        try (WriteAheadLog recovered = WriteAheadLog.open(walFile)) {
            assertEquals(1L, recovered.lastIndex());
            assertEquals(sizeAfterE1, Files.size(walFile));
        }

        // Case 4: Zero-filled tail bytes (OS crash pre-allocation / zero-fill).
        try (RandomAccessFile raf = new RandomAccessFile(walFile.toFile(), "rw")) {
            raf.seek(raf.length());
            raf.write(new byte[32]);
        }
        try (WriteAheadLog recovered = WriteAheadLog.open(walFile)) {
            assertEquals(1L, recovered.lastIndex());
            assertEquals(sizeAfterE1, Files.size(walFile));
        }
    }

    @Test
    void walThrowsOnNonTrailingCorruption() throws Exception {
        Path walFile = tempDir.resolve("raft.wal");
        LogEntry e1 = new LogEntry(1L, 1L, Command.put("k1", "value-one"));
        LogEntry e2 = new LogEntry(2L, 1L, Command.put("k2", "value-two"));

        long e1EndOffset;
        try (WriteAheadLog wal = WriteAheadLog.open(walFile)) {
            wal.append(e1);
            e1EndOffset = wal.fileSizeBytes();
            wal.append(e2);
        }

        // Corrupt the last byte of entry #1 while entry #2 remains intact after it.
        try (RandomAccessFile raf = new RandomAccessFile(walFile.toFile(), "rw")) {
            long pos = e1EndOffset - 1;
            raf.seek(pos);
            int b = raf.read();
            raf.seek(pos);
            raf.write(b ^ 0xFF);
        }

        WalCorruptionException ex = assertThrows(WalCorruptionException.class, () -> WriteAheadLog.open(walFile));
        assertTrue(ex.getMessage().contains("CRC mismatch"));
    }
}
