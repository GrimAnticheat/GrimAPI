package ac.grim.grimac.internal.storage.blob;

import ac.grim.grimac.api.storage.blob.BlobRef;
import ac.grim.grimac.api.storage.blob.BlobStore;
import ac.grim.grimac.api.storage.blob.NoSuchBlobException;
import org.jetbrains.annotations.ApiStatus;
import org.jetbrains.annotations.NotNull;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.nio.channels.Channels;
import java.nio.channels.FileChannel;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.attribute.BasicFileAttributes;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.UUID;
import java.util.stream.Stream;

/**
 * Atomic local-filesystem {@link BlobStore}. Writes stream into a sibling temp
 * file, {@link FileChannel#force(boolean) fsync}s data before finalizing via
 * {@link StandardCopyOption#ATOMIC_MOVE}, and deletes the temp file on any
 * failure so partial writes never become visible. Strictly validates
 * namespaces, keys, prefixes, and symlink targets against root escape.
 */
@ApiStatus.Internal
public final class FileBlobStore implements BlobStore {

    public static final String BACKEND_ID = "file";

    private final Path root;
    private final long maxBlobBytes;
    private static final Set<Path> ACTIVE_UPLOADS = ConcurrentHashMap.newKeySet();

    public FileBlobStore(@NotNull Path rootDir) {
        this(rootDir, 0L);
    }

    public FileBlobStore(@NotNull Path rootDir, long maxBlobBytes) {
        if (maxBlobBytes < 0) throw new IllegalArgumentException("maxBlobBytes must be non-negative");
        this.maxBlobBytes = maxBlobBytes;
        this.root = rootDir.toAbsolutePath().normalize();
    }

    @Override
    public @NotNull String backendId() {
        return BACKEND_ID;
    }

    @Override
    public @NotNull BlobRef put(@NotNull String namespace, @NotNull InputStream in, @NotNull BlobPutOptions opts)
            throws IOException {
        return put(namespace, UUID.randomUUID().toString(), in, opts);
    }

    @Override
    public @NotNull BlobRef put(
            @NotNull String namespace,
            @NotNull String key,
            @NotNull InputStream in,
            @NotNull BlobPutOptions opts) throws IOException {
        return put(namespace, key, in::transferTo, opts);
    }

    @Override
    public @NotNull BlobRef put(
            @NotNull String namespace,
            @NotNull OutputStreamConsumer producer,
            @NotNull BlobPutOptions opts) throws IOException {
        return put(namespace, UUID.randomUUID().toString(), producer, opts);
    }

    @Override
    public @NotNull BlobRef put(
            @NotNull String namespace,
            @NotNull String key,
            @NotNull OutputStreamConsumer producer,
            @NotNull BlobPutOptions opts) throws IOException {
        return put(namespace, key, producer, opts, WriteCommit.NOOP);
    }

    @NotNull BlobRef put(
            @NotNull String namespace,
            @NotNull String key,
            @NotNull OutputStreamConsumer producer,
            @NotNull BlobPutOptions opts,
            @NotNull WriteCommit writeCommit) throws IOException {
        String fullKey = joinAndValidate(namespace, key);
        Path target = resolveUnderRoot(fullKey);
        Path parent = target.getParent();
        verifyExistingAncestorsUnderRoot(parent);
        Files.createDirectories(parent);
        verifyRealContainment(parent);

        Path tmp = Files.createTempFile(parent, BlobPaths.TEMP_PREFIX, BlobPaths.TEMP_SUFFIX);
        ACTIVE_UPLOADS.add(tmp);
        long written;
        try {
            try (FileChannel channel = FileChannel.open(tmp,
                    StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING)) {
                CountingOutputStream out = new CountingOutputStream(Channels.newOutputStream(channel));
                producer.writeTo(out);
                out.flush();
                out.checkLimit(0);
                writeCommit.verify();
                channel.force(true);
                written = out.written;
            }
            writeCommit.commit(() -> Files.move(
                    tmp, target, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING));
        } catch (Throwable t) {
            try { Files.deleteIfExists(tmp); } catch (IOException suppressed) { t.addSuppressed(suppressed); }
            if (t instanceof IOException io) throw io;
            if (t instanceof RuntimeException re) throw re;
            throw (Error) t;
        } finally {
            ACTIVE_UPLOADS.remove(tmp);
        }
        return new BlobRef(BACKEND_ID, fullKey, written, opts.contentType());
    }

    @Override
    public @NotNull InputStream get(@NotNull BlobRef ref) throws IOException {
        try {
            Path target = resolveRef(ref);
            if (!Files.isRegularFile(target)) throw new NoSuchBlobException(ref);
            return Files.newInputStream(target);
        } catch (NoSuchFileException removed) {
            throw new NoSuchBlobException(ref);
        }
    }

    @Override
    public long size(@NotNull BlobRef ref) throws IOException {
        try {
            Path target = resolveRef(ref);
            if (!Files.isRegularFile(target)) throw new NoSuchBlobException(ref);
            return Files.size(target);
        } catch (NoSuchFileException removed) {
            throw new NoSuchBlobException(ref);
        }
    }

    @Override
    public boolean has(@NotNull BlobRef ref) throws IOException {
        try {
            return Files.isRegularFile(resolveRef(ref));
        } catch (NoSuchFileException removed) {
            return false;
        }
    }

    @Override
    public void delete(@NotNull BlobRef ref) throws IOException {
        delete(ref, WriteCommit.NOOP);
    }

    void delete(@NotNull BlobRef ref, @NotNull WriteCommit writeCommit) throws IOException {
        try {
            Path target = resolveRef(ref);
            writeCommit.commit(() -> {
                if (Files.isRegularFile(target)) Files.deleteIfExists(target);
            });
        } catch (NoSuchFileException removed) {
            // A concurrent delete already removed the requested key.
        }
    }

    void delete(@NotNull String namespace, @NotNull String key, @NotNull WriteCommit writeCommit) throws IOException {
        delete(new BlobRef(BACKEND_ID, joinAndValidate(namespace, key), -1L, null), writeCommit);
    }

    @Override
    public @NotNull Stream<BlobRef> list(@NotNull String namespace, @NotNull String prefix) throws IOException {
        BlobPaths.validateRelativePath(namespace, "namespace");
        BlobPaths.validatePrefix(prefix);
        Path nsDir = resolveUnderRoot(namespace);
        if (!Files.isDirectory(nsDir)) return Stream.empty();
        verifyRealContainment(nsDir);

        Path walkRoot = nsDir;
        int lastSlash = prefix.lastIndexOf('/');
        if (lastSlash > 0) {
            Path sub = resolveUnderRoot(namespace + "/" + prefix.substring(0, lastSlash));
            if (!Files.isDirectory(sub)) return Stream.empty();
            verifyRealContainment(sub);
            walkRoot = sub;
        }

        String keyPrefix = namespace + "/" + prefix;
        return Files.walk(walkRoot)
                .filter(p -> !Files.isSymbolicLink(p))
                .filter(Files::isRegularFile)
                .filter(p -> !BlobPaths.isTempName(p.getFileName().toString()))
                .map(this::toBlobRefOrNull)
                .filter(Objects::nonNull)
                .filter(ref -> ref.key().startsWith(keyPrefix));
    }

    private BlobRef toBlobRefOrNull(@NotNull Path file) {
        String key = root.relativize(file).toString().replace('\\', '/');
        try {
            return new BlobRef(BACKEND_ID, key, Files.size(file), null);
        } catch (NoSuchFileException concurrentlyDeleted) {
            return null;
        } catch (IOException e) {
            throw new UncheckedIOException("failed to stat blob " + key, e);
        }
    }

    private @NotNull Path resolveRef(@NotNull BlobRef ref) throws IOException {
        if (!BACKEND_ID.equals(ref.backendId())) {
            throw new IllegalArgumentException(
                    "BlobRef backendId '" + ref.backendId() + "' does not match '" + BACKEND_ID + "'");
        }
        BlobPaths.validateRelativePath(ref.key(), "ref.key");
        Path target = resolveUnderRoot(ref.key());
        if (Files.exists(target)) verifyRealContainment(target);
        return target;
    }

    private @NotNull Path resolveUnderRoot(@NotNull String relativeKey) {
        Path resolved = root.resolve(relativeKey).normalize();
        if (!resolved.startsWith(root) || resolved.equals(root)) {
            throw new IllegalArgumentException("path escapes blob root: " + relativeKey);
        }
        return resolved;
    }

    private void verifyExistingAncestorsUnderRoot(@NotNull Path dir) throws IOException {
        Path cur = dir;
        while (cur != null && !cur.equals(root)) {
            if (Files.exists(cur)) {
                verifyRealContainment(cur);
                return;
            }
            cur = cur.getParent();
        }
    }

    private void verifyRealContainment(@NotNull Path existingPath) throws IOException {
        Path realRoot = Files.exists(root) ? root.toRealPath() : root;
        Path realTarget = existingPath.toRealPath();
        if (!realTarget.startsWith(realRoot) || realTarget.equals(realRoot)) {
            throw new IllegalArgumentException("symlink target escapes blob root: " + existingPath);
        }
    }

    private static @NotNull String joinAndValidate(@NotNull String namespace, @NotNull String key) {
        BlobPaths.validateRelativePath(namespace, "namespace");
        BlobPaths.validateRelativePath(key, "key");
        return namespace + "/" + key;
    }

    /** Sweep the dedicated blob root without following links or touching in-flight writes. */
    long deleteExpired(long cutoffMs, WriteCommit commit) throws IOException {
        if (!Files.isDirectory(root, LinkOption.NOFOLLOW_LINKS)) return 0L;
        class Sweep extends SimpleFileVisitor<Path> {
            long deleted;

            @Override
            public FileVisitResult visitFile(Path file, BasicFileAttributes attrs) throws IOException {
                if (Thread.currentThread().isInterrupted()) return FileVisitResult.TERMINATE;
                if (!attrs.isRegularFile() || attrs.lastModifiedTime().toMillis() >= cutoffMs
                        || root.equals(file.getParent()) || ACTIVE_UPLOADS.contains(file)) {
                    return FileVisitResult.CONTINUE;
                }
                // A producer can have replaced this key since the walk read its attributes.
                commit.commit(() -> {
                    try {
                        BasicFileAttributes current = Files.readAttributes(
                                file, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
                        if (current.isRegularFile() && current.lastModifiedTime().toMillis() < cutoffMs
                                && Files.deleteIfExists(file)) deleted++;
                    } catch (NoSuchFileException removed) {
                        // An explicit delete won the race.
                    }
                });
                return FileVisitResult.CONTINUE;
            }

            @Override
            public FileVisitResult visitFileFailed(Path file, IOException error) throws IOException {
                if (error instanceof NoSuchFileException) return FileVisitResult.CONTINUE;
                throw error;
            }
        }
        Sweep sweep = new Sweep();
        Files.walkFileTree(root, sweep);
        return sweep.deleted;
    }

    /** Serializes the final brief filesystem mutation with lifecycle and ownership transitions. */
    @ApiStatus.Internal
    public interface WriteCommit {
        WriteCommit NOOP = ThrowingIoAction::run;

        /** Fast lock-free pre-check run before fsync so aborted writes skip disk sync. */
        default void verify() {}

        /** Atomically verifies lifecycle/ownership and runs {@code action}. */
        void commit(@NotNull ThrowingIoAction action) throws IOException;

        @FunctionalInterface
        interface ThrowingIoAction {
            void run() throws IOException;
        }
    }

    private final class CountingOutputStream extends OutputStream {
        private final OutputStream delegate;
        private boolean exceeded;
        long written;

        private void checkLimit(int length) throws IOException {
            if (exceeded || (maxBlobBytes > 0 && length > maxBlobBytes - written)) {
                exceeded = true;
                throw new IOException("Blob exceeds max-blob-bytes (" + maxBlobBytes + ")");
            }
        }

        CountingOutputStream(OutputStream delegate) { this.delegate = delegate; }

        @Override public void write(int b) throws IOException { checkLimit(1); delegate.write(b); written++; }
        @Override public void write(byte[] b, int off, int len) throws IOException { checkLimit(len); delegate.write(b, off, len); written += len; }
        @Override public void flush() throws IOException { delegate.flush(); }
        @Override public void close() throws IOException { delegate.flush(); }
    }
}
