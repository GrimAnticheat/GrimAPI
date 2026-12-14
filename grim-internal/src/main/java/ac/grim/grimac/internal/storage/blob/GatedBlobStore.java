package ac.grim.grimac.internal.storage.blob;

import ac.grim.grimac.api.storage.blob.BlobRef;
import ac.grim.grimac.api.storage.blob.BlobStore;
import org.jetbrains.annotations.ApiStatus;
import org.jetbrains.annotations.NotNull;

import java.io.IOException;
import java.io.InputStream;
import java.util.UUID;
import java.util.function.Supplier;
import java.util.stream.Stream;

/**
 * {@link BlobStore} decorator enforcing {@code DataStore} lifecycle and
 * lease-pinned ownership gating. Reads require the store to remain open; writes
 * and deletes capture the active ownership lease at start and serialize the
 * final mutation with lifecycle and ownership transitions so a paused operation
 * from an older lease cannot overwrite or delete a newer lease's blob.
 */
@ApiStatus.Internal
public final class GatedBlobStore implements BlobStore {

    private final BlobStore delegate;
    private final Runnable readGate;
    private final Supplier<FileBlobStore.WriteCommit> beginWrite;

    public GatedBlobStore(
            @NotNull BlobStore delegate,
            @NotNull Runnable readGate,
            @NotNull Supplier<FileBlobStore.WriteCommit> beginWrite) {
        this.delegate = delegate;
        this.readGate = readGate;
        this.beginWrite = beginWrite;
    }

    @Override
    public @NotNull String backendId() {
        return delegate.backendId();
    }

    @Override
    public @NotNull BlobRef put(@NotNull String namespace, @NotNull InputStream in, @NotNull BlobPutOptions opts)
            throws IOException {
        return put(namespace, (OutputStreamConsumer) in::transferTo, opts);
    }

    @Override
    public @NotNull BlobRef put(
            @NotNull String namespace,
            @NotNull String key,
            @NotNull InputStream in,
            @NotNull BlobPutOptions opts) throws IOException {
        return put(namespace, key, (OutputStreamConsumer) in::transferTo, opts);
    }

    @Override
    public @NotNull BlobRef put(
            @NotNull String namespace,
            @NotNull OutputStreamConsumer producer,
            @NotNull BlobPutOptions opts) throws IOException {
        FileBlobStore.WriteCommit commit = beginWrite.get();
        if (delegate instanceof FileBlobStore fbs) {
            return fbs.put(namespace, UUID.randomUUID().toString(), producer, opts, commit);
        }
        return delegate.put(namespace, guarded(producer, commit), opts);
    }

    @Override
    public @NotNull BlobRef put(
            @NotNull String namespace,
            @NotNull String key,
            @NotNull OutputStreamConsumer producer,
            @NotNull BlobPutOptions opts) throws IOException {
        FileBlobStore.WriteCommit commit = beginWrite.get();
        if (delegate instanceof FileBlobStore fbs) {
            return fbs.put(namespace, key, producer, opts, commit);
        }
        return delegate.put(namespace, key, guarded(producer, commit), opts);
    }

    @Override
    public @NotNull InputStream get(@NotNull BlobRef ref) throws IOException {
        readGate.run();
        return delegate.get(ref);
    }

    @Override
    public @NotNull InputStream get(@NotNull String namespace, @NotNull String key) throws IOException {
        readGate.run();
        return delegate.get(namespace, key);
    }

    @Override
    public long size(@NotNull BlobRef ref) throws IOException {
        readGate.run();
        return delegate.size(ref);
    }

    @Override
    public long size(@NotNull String namespace, @NotNull String key) throws IOException {
        readGate.run();
        return delegate.size(namespace, key);
    }

    @Override
    public boolean has(@NotNull BlobRef ref) throws IOException {
        readGate.run();
        return delegate.has(ref);
    }

    @Override
    public boolean has(@NotNull String namespace, @NotNull String key) throws IOException {
        readGate.run();
        return delegate.has(namespace, key);
    }

    @Override
    public void delete(@NotNull BlobRef ref) throws IOException {
        FileBlobStore.WriteCommit commit = beginWrite.get();
        if (delegate instanceof FileBlobStore fbs) {
            fbs.delete(ref, commit);
            return;
        }
        commit.commit(() -> delegate.delete(ref));
    }

    @Override
    public void delete(@NotNull String namespace, @NotNull String key) throws IOException {
        FileBlobStore.WriteCommit commit = beginWrite.get();
        if (delegate instanceof FileBlobStore fbs) {
            fbs.delete(namespace, key, commit);
            return;
        }
        commit.commit(() -> delegate.delete(namespace, key));
    }

    @Override
    public @NotNull Stream<BlobRef> list(@NotNull String namespace, @NotNull String prefix) throws IOException {
        readGate.run();
        return delegate.list(namespace, prefix);
    }

    /** Check the lifetime on cached views as well as after a potentially long producer. */
    public GatedBlobStore withLifetime(Runnable check) {
        return new GatedBlobStore(delegate, () -> {
            check.run();
            readGate.run();
        }, () -> {
            check.run();
            FileBlobStore.WriteCommit lease = beginWrite.get();
            return new FileBlobStore.WriteCommit() {
                @Override public void verify() {
                    check.run();
                    lease.verify();
                }

                @Override public void commit(@NotNull ThrowingIoAction action) throws IOException {
                    lease.commit(() -> {
                        check.run();
                        action.run();
                    });
                }
            };
        });
    }

    /** Pin the entire sweep to the current lease and serialize each individual removal. */
    public long deleteExpired(long cutoffMs) throws IOException {
        return delegate instanceof FileBlobStore files ? files.deleteExpired(cutoffMs, beginWrite.get()) : 0L;
    }

    private static OutputStreamConsumer guarded(OutputStreamConsumer producer, FileBlobStore.WriteCommit commit) {
        return out -> {
            producer.writeTo(out);
            commit.verify();
        };
    }
}
