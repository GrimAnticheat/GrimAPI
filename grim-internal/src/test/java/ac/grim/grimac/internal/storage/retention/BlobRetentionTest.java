package ac.grim.grimac.internal.storage.retention;

import ac.grim.grimac.api.storage.blob.BlobStore;
import ac.grim.grimac.api.storage.config.RetentionRule;
import ac.grim.grimac.api.storage.config.WritePathConfig;
import ac.grim.grimac.api.storage.instance.ServerOwnershipGate;
import ac.grim.grimac.internal.storage.blob.FileBlobStore;
import ac.grim.grimac.internal.storage.core.DataStoreImpl;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.util.Map;
import java.util.UUID;
import java.util.logging.Logger;

import static ac.grim.grimac.api.storage.blob.BlobStore.BlobPutOptions.EMPTY;
import static org.junit.jupiter.api.Assertions.*;

class BlobRetentionTest {
    private static final Logger LOG = Logger.getLogger("blob-retention");

    @Test
    void fileStoreIsLazyAndRejectsOversizeReplacementEvenIfProducerCatchesError(@TempDir Path temp) throws Exception {
        Path root = temp.resolve("blobs");
        FileBlobStore files = new FileBlobStore(root, 3);
        assertFalse(Files.exists(root));
        files.put("docs", "one", out -> out.write(new byte[]{1, 2, 3}), EMPTY);
        assertThrows(IOException.class, () -> files.put("docs", "one", out -> {
            out.write(9);
            assertThrows(IOException.class, () -> out.write(new byte[3]));
        }, EMPTY));
        assertArrayEquals(new byte[]{1, 2, 3}, Files.readAllBytes(root.resolve("docs/one")));
        try (var contents = Files.list(root.resolve("docs"))) {
            assertEquals(1, contents.count());
        }
    }

    @Test
    void sweepRequiresBothOptInsAndOwnershipAndSkipsActiveUploads(@TempDir Path temp) throws Exception {
        ServerOwnershipGate gate = new ServerOwnershipGate(true);
        gate.open(UUID.randomUUID(), UUID.randomUUID(), 60_000, 0);
        Path root = temp.resolve("blobs");
        DataStoreImpl store = new DataStoreImpl(WritePathConfig.defaults(), LOG)
                .withOwnershipGate(gate).withBlobStore(new FileBlobStore(root));
        store.start();
        RetentionRule oneDay = new RetentionRule(true, 1);
        try (RetentionSweeper off = new RetentionSweeper(store, Map.of(), false, oneDay, LOG);
             RetentionSweeper noRule = new RetentionSweeper(store, Map.of(), true, RetentionRule.DISABLED, LOG);
             RetentionSweeper on = new RetentionSweeper(store, Map.of(), true, oneDay, LOG)) {
            assertFalse(off.isScheduled());
            assertFalse(noRule.isScheduled());
            assertTrue(on.isScheduled());
            on.sweepOnce();
            assertFalse(Files.exists(root));
            BlobStore files = store.blobStore().orElseThrow();
            files.put("docs", "old", out -> out.write(7), EMPTY);
            files.put("docs", "fresh", out -> out.write(8), EMPTY);
            Path old = root.resolve("docs/old");
            Path abandoned = Files.createFile(root.resolve("docs/.blob-abandoned.tmp"));
            Files.setLastModifiedTime(old, FileTime.fromMillis(1));
            Files.setLastModifiedTime(abandoned, FileTime.fromMillis(1));
            off.sweepOnce();
            noRule.sweepOnce();
            assertTrue(Files.exists(old));
            gate.close("recovery");
            on.sweepOnce();
            assertTrue(Files.exists(old));
            gate.open(UUID.randomUUID(), UUID.randomUUID(), 60_000, 0);
            on.sweepOnce();
            assertFalse(Files.exists(old));
            assertFalse(Files.exists(abandoned));
            files.put("docs", "paused", out -> {
                try (var filesInNamespace = Files.list(root.resolve("docs"))) {
                    Path inFlight = filesInNamespace.filter(p -> p.toString().endsWith(".tmp")).findFirst().orElseThrow();
                    Files.setLastModifiedTime(inFlight, FileTime.fromMillis(1));
                    on.sweepOnce();
                    assertTrue(Files.exists(inFlight));
                }
                out.write(23);
            }, EMPTY);
            assertTrue(files.has("docs", "paused"));
            assertTrue(files.has("docs", "fresh"));
        } finally {
            store.flushAndClose(2000L);
        }
    }
}
