package ac.grim.grimac.internal.storage.blob;

import ac.grim.grimac.api.storage.blob.BlobRef;
import ac.grim.grimac.api.storage.blob.BlobStore;
import ac.grim.grimac.api.storage.blob.NoSuchBlobException;
import ac.grim.grimac.api.storage.instance.ServerOwnershipGate;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;
import java.util.zip.GZIPInputStream;
import java.util.zip.GZIPOutputStream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class FileBlobStoreTest {

    @Test
    void streamingAndKeyedRoundTripAndListing(@TempDir Path root) throws Exception {
        FileBlobStore store = new FileBlobStore(root);
        assertEquals("file", store.backendId());

        byte[] streamed = "hello-stream".getBytes(StandardCharsets.UTF_8);
        BlobRef randomRef = store.put("logs", new ByteArrayInputStream(streamed),
                new BlobStore.BlobPutOptions("text/plain", streamed.length, null));
        assertEquals(streamed.length, randomRef.sizeBytes());
        assertEquals("text/plain", randomRef.contentType());
        assertTrue(store.has(randomRef));
        assertEquals(streamed.length, store.size(randomRef));
        try (InputStream in = store.get(randomRef)) {
            assertArrayEquals(streamed, in.readAllBytes());
        }

        byte[] produced = "atomic-producer-bytes".getBytes(StandardCharsets.UTF_8);
        BlobRef keyed = store.put("chunks", "a/b/c.bin", out -> out.write(produced), BlobStore.BlobPutOptions.EMPTY);
        assertEquals("chunks/a/b/c.bin", keyed.key());
        assertTrue(store.has("chunks", "a/b/c.bin"));
        assertEquals(produced.length, store.size("chunks", "a/b/c.bin"));
        try (InputStream in = store.get("chunks", "a/b/c.bin")) {
            assertArrayEquals(produced, in.readAllBytes());
        }

        store.put("chunks", "a/other.bin", new ByteArrayInputStream(new byte[]{1, 2}), BlobStore.BlobPutOptions.EMPTY);
        try (Stream<BlobRef> listed = store.list("chunks", "a/b/")) {
            List<String> keys = listed.map(BlobRef::key).toList();
            assertEquals(List.of("chunks/a/b/c.bin"), keys);
        }

        store.delete("chunks", "a/b/c.bin");
        assertFalse(store.has("chunks", "a/b/c.bin"));
        assertThrows(NoSuchBlobException.class, () -> store.get("chunks", "a/b/c.bin"));
        assertThrows(NoSuchBlobException.class, () -> store.size("chunks", "a/b/c.bin"));
    }

    @Test
    void abortOnProducerThrowLeavesNoPartialOrTempFile(@TempDir Path root) throws Exception {
        FileBlobStore store = new FileBlobStore(root);
        byte[] original = "original-content".getBytes(StandardCharsets.UTF_8);
        store.put("ns", "item", new ByteArrayInputStream(original), BlobStore.BlobPutOptions.EMPTY);

        assertThrows(IOException.class, () -> store.put("ns", "item", out -> {
            out.write("partial-corrupt".getBytes(StandardCharsets.UTF_8));
            throw new IOException("simulated producer failure");
        }, BlobStore.BlobPutOptions.EMPTY));

        try (InputStream in = store.get("ns", "item")) {
            assertArrayEquals(original, in.readAllBytes());
        }
        try (Stream<Path> files = Files.walk(root)) {
            List<Path> temps = files.filter(p -> p.getFileName().toString().endsWith(".tmp")).toList();
            assertEquals(List.of(), temps, "aborted write must clean up sibling temp file");
        }
    }

    @Test
    void rejectsPathTraversalAndIllegalSegments(@TempDir Path root) {
        FileBlobStore store = new FileBlobStore(root);
        byte[] data = {42};
        String[] badInputs = {"", "/", "/abs", "a//b", "../escape", "a/../b", "a/./b", "a\\b", "bad\0name", "trail/"};

        for (String bad : badInputs) {
            assertThrows(IllegalArgumentException.class,
                    () -> store.put(bad, "k", new ByteArrayInputStream(data), BlobStore.BlobPutOptions.EMPTY),
                    "expected namespace rejection: " + bad);
            assertThrows(IllegalArgumentException.class,
                    () -> store.put("ns", bad, new ByteArrayInputStream(data), BlobStore.BlobPutOptions.EMPTY),
                    "expected key rejection: " + bad);
        }
        assertThrows(IllegalArgumentException.class, () -> store.has(new BlobRef("file", "../outside", 0, null)));
        assertThrows(IllegalArgumentException.class, () -> store.list("ns", "../escape"));
        assertThrows(IllegalArgumentException.class,
                () -> store.put("ns", ".blob-secret.tmp", new ByteArrayInputStream(data), BlobStore.BlobPutOptions.EMPTY));
        assertThrows(IllegalArgumentException.class, () -> store.has(new BlobRef("s3", "ns/k", 0, null)));
    }

    @Test
    void deleteIgnoresDirectoriesAndRejectsSymlinkEscape(@TempDir Path root, @TempDir Path outside) throws Exception {
        FileBlobStore store = new FileBlobStore(root);
        store.put("ns", "dir/child.bin", new ByteArrayInputStream(new byte[]{1}), BlobStore.BlobPutOptions.EMPTY);
        Path dirPath = root.resolve("ns/dir");
        store.delete("ns", "dir");
        assertTrue(Files.isDirectory(dirPath), "delete on a directory key must not remove the directory");

        Files.write(outside.resolve("secret.txt"), "nope".getBytes(StandardCharsets.UTF_8));
        Files.createDirectories(root.resolve("ns"));
        Files.createSymbolicLink(root.resolve("ns/escape"), outside);
        assertThrows(IllegalArgumentException.class, () -> store.get("ns", "escape/secret.txt"));
        assertThrows(IllegalArgumentException.class,
                () -> store.put("ns", "escape/write.txt", new ByteArrayInputStream(new byte[]{9}), BlobStore.BlobPutOptions.EMPTY));
    }

    @Test
    void producerClosingWrapperStreamInTryWithResourcesPublishesCompressedBytes(@TempDir Path root) throws Exception {
        FileBlobStore store = new FileBlobStore(root);
        byte[] plain = "repeated-payload-".repeat(64).getBytes(StandardCharsets.UTF_8);

        BlobRef ref = store.put("archive", "item.gz", out -> {
            try (GZIPOutputStream gz = new GZIPOutputStream(out)) {
                gz.write(plain);
            }
        }, new BlobStore.BlobPutOptions("application/gzip", -1L, null));

        assertEquals(Files.size(root.resolve("archive/item.gz")), ref.sizeBytes());
        assertTrue(ref.sizeBytes() > 0 && ref.sizeBytes() < plain.length);
        try (InputStream raw = store.get(ref);
             GZIPInputStream gunzip = new GZIPInputStream(raw)) {
            assertArrayEquals(plain, gunzip.readAllBytes());
        }
    }

    @Test
    void mutationBoundarySerializationPreventsStaleMoveAndDeleteAcrossOwnershipRecovery(@TempDir Path root) throws Exception {
        FileBlobStore store = new FileBlobStore(root);
        ServerOwnershipGate gate = new ServerOwnershipGate(true);
        gate.open(UUID.randomUUID(), UUID.randomUUID(), 30_000L, 0L);

        // 1. Old writer paused right after fsync, immediately before atomic move commit.
        long leaseA = gate.activeLeaseGeneration();
        CountDownLatch atMoveBoundary = new CountDownLatch(1);
        CountDownLatch resumeMove = new CountDownLatch(1);
        AtomicReference<Throwable> moveFailure = new AtomicReference<>();
        FileBlobStore.WriteCommit delayedMove = action -> {
            atMoveBoundary.countDown();
            awaitLatch(resumeMove);
            gate.runUnderLease(leaseA, action::run);
        };
        Thread oldWriter = new Thread(() -> {
            try {
                store.put("archive", "today", out -> out.write(3), BlobStore.BlobPutOptions.EMPTY, delayedMove);
            } catch (Throwable t) {
                moveFailure.set(t);
            }
        });
        oldWriter.start();
        assertTrue(atMoveBoundary.await(5, TimeUnit.SECONDS));

        gate.close("ownership-recovery");
        gate.open(UUID.randomUUID(), UUID.randomUUID(), 30_000L, 0L);
        long leaseB = gate.activeLeaseGeneration();
        store.put("archive", "today", out -> out.write(4), BlobStore.BlobPutOptions.EMPTY,
                action -> gate.runUnderLease(leaseB, action::run));

        resumeMove.countDown();
        oldWriter.join(5_000L);
        assertTrue(moveFailure.get() instanceof IllegalStateException, "expected stale move rejection, got: " + moveFailure.get());
        try (InputStream in = store.get("archive", "today")) {
            assertArrayEquals(new byte[]{4}, in.readAllBytes());
        }

        // 2. Old delete paused right before unlink commit must not delete newer lease's blob.
        CountDownLatch atDeleteBoundary = new CountDownLatch(1);
        CountDownLatch resumeDelete = new CountDownLatch(1);
        AtomicReference<Throwable> deleteFailure = new AtomicReference<>();
        FileBlobStore.WriteCommit delayedDelete = action -> {
            atDeleteBoundary.countDown();
            awaitLatch(resumeDelete);
            gate.runUnderLease(leaseB, action::run);
        };
        Thread oldDeleter = new Thread(() -> {
            try {
                store.delete("archive", "today", delayedDelete);
            } catch (Throwable t) {
                deleteFailure.set(t);
            }
        });
        oldDeleter.start();
        assertTrue(atDeleteBoundary.await(5, TimeUnit.SECONDS));

        gate.close("ownership-recovery");
        gate.open(UUID.randomUUID(), UUID.randomUUID(), 30_000L, 0L);
        long leaseC = gate.activeLeaseGeneration();
        store.put("archive", "today", out -> out.write(5), BlobStore.BlobPutOptions.EMPTY,
                action -> gate.runUnderLease(leaseC, action::run));

        resumeDelete.countDown();
        oldDeleter.join(5_000L);
        assertTrue(deleteFailure.get() instanceof IllegalStateException, "expected stale delete rejection, got: " + deleteFailure.get());
        try (InputStream in = store.get("archive", "today")) {
            assertArrayEquals(new byte[]{5}, in.readAllBytes());
        }

        // 3. Ownership transition serializes with an in-progress commit critical section.
        CountDownLatch insideCritical = new CountDownLatch(1);
        CountDownLatch releaseCritical = new CountDownLatch(1);
        Thread inFlightMove = new Thread(() -> {
            try {
                store.put("archive", "today", out -> out.write(3), BlobStore.BlobPutOptions.EMPTY,
                        action -> gate.runUnderLease(leaseC, () -> {
                            insideCritical.countDown();
                            awaitLatch(releaseCritical);
                            action.run();
                        }));
            } catch (IOException e) {
                throw new RuntimeException(e);
            }
        });
        inFlightMove.start();
        assertTrue(insideCritical.await(5, TimeUnit.SECONDS));

        Thread recoveryWriter = new Thread(() -> {
            try {
                gate.close("ownership-recovery");
                gate.open(UUID.randomUUID(), UUID.randomUUID(), 30_000L, 0L);
                long leaseD = gate.activeLeaseGeneration();
                store.put("archive", "today", out -> out.write(6), BlobStore.BlobPutOptions.EMPTY,
                        action -> gate.runUnderLease(leaseD, action::run));
            } catch (IOException e) {
                throw new RuntimeException(e);
            }
        });
        recoveryWriter.start();
        Thread.sleep(50L);
        assertTrue(recoveryWriter.isAlive(), "ownership close must wait for in-flight commit critical section");
        releaseCritical.countDown();
        inFlightMove.join(5_000L);
        recoveryWriter.join(5_000L);

        try (InputStream in = store.get("archive", "today")) {
            assertArrayEquals(new byte[]{6}, in.readAllBytes());
        }
        try (Stream<Path> files = Files.walk(root)) {
            assertEquals(List.of(), files.filter(p -> p.getFileName().toString().endsWith(".tmp")).toList());
        }
    }

    private static void awaitLatch(CountDownLatch latch) {
        try {
            assertTrue(latch.await(5, TimeUnit.SECONDS));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException(e);
        }
    }
}
