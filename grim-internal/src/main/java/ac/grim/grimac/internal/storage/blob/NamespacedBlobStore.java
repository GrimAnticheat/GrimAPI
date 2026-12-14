package ac.grim.grimac.internal.storage.blob;

import ac.grim.grimac.api.storage.blob.BlobRef;
import ac.grim.grimac.api.storage.blob.BlobStore;
import ac.grim.grimac.api.storage.registry.ExtensionId;
import ac.grim.grimac.api.storage.registry.StoreId;
import org.jetbrains.annotations.ApiStatus;
import org.jetbrains.annotations.NotNull;

import java.io.IOException;
import java.io.InputStream;
import java.util.stream.Stream;

/**
 * Extension-isolated {@link BlobStore} view. Every namespace is prefixed with
 * {@code ext/<escapedExtensionId>/} (bijective lowercase encoding so
 * case-insensitive filesystems never alias {@code Alpha} and {@code alpha}),
 * and every {@link BlobRef}-taking operation enforces that the ref's key stays
 * strictly inside that prefix so an extension cannot read, probe, or delete
 * another extension's blobs.
 */
@ApiStatus.Internal
public final class NamespacedBlobStore implements BlobStore {

    private final BlobStore delegate;
    private final ExtensionId extensionId;
    private final String prefix;

    public NamespacedBlobStore(@NotNull BlobStore delegate, @NotNull ExtensionId extensionId) {
        this.delegate = delegate;
        this.extensionId = extensionId;
        this.prefix = "ext/" + StoreId.escapeSegment(extensionId.value()) + "/";
    }

    @Override
    public @NotNull String backendId() {
        return delegate.backendId();
    }

    @Override
    public @NotNull BlobRef put(@NotNull String namespace, @NotNull InputStream in, @NotNull BlobPutOptions opts)
            throws IOException {
        return delegate.put(qualifyNamespace(namespace), in, opts);
    }

    @Override
    public @NotNull BlobRef put(
            @NotNull String namespace,
            @NotNull String key,
            @NotNull InputStream in,
            @NotNull BlobPutOptions opts) throws IOException {
        BlobPaths.validateRelativePath(key, "key");
        return delegate.put(qualifyNamespace(namespace), key, in, opts);
    }

    @Override
    public @NotNull BlobRef put(
            @NotNull String namespace,
            @NotNull OutputStreamConsumer producer,
            @NotNull BlobPutOptions opts) throws IOException {
        return delegate.put(qualifyNamespace(namespace), producer, opts);
    }

    @Override
    public @NotNull BlobRef put(
            @NotNull String namespace,
            @NotNull String key,
            @NotNull OutputStreamConsumer producer,
            @NotNull BlobPutOptions opts) throws IOException {
        BlobPaths.validateRelativePath(key, "key");
        return delegate.put(qualifyNamespace(namespace), key, producer, opts);
    }

    @Override
    public @NotNull InputStream get(@NotNull BlobRef ref) throws IOException {
        return delegate.get(requireOwned(ref));
    }

    @Override
    public @NotNull InputStream get(@NotNull String namespace, @NotNull String key) throws IOException {
        BlobPaths.validateRelativePath(key, "key");
        return delegate.get(qualifyNamespace(namespace), key);
    }

    @Override
    public long size(@NotNull BlobRef ref) throws IOException {
        return delegate.size(requireOwned(ref));
    }

    @Override
    public long size(@NotNull String namespace, @NotNull String key) throws IOException {
        BlobPaths.validateRelativePath(key, "key");
        return delegate.size(qualifyNamespace(namespace), key);
    }

    @Override
    public boolean has(@NotNull BlobRef ref) throws IOException {
        return delegate.has(requireOwned(ref));
    }

    @Override
    public boolean has(@NotNull String namespace, @NotNull String key) throws IOException {
        BlobPaths.validateRelativePath(key, "key");
        return delegate.has(qualifyNamespace(namespace), key);
    }

    @Override
    public void delete(@NotNull BlobRef ref) throws IOException {
        delegate.delete(requireOwned(ref));
    }

    @Override
    public void delete(@NotNull String namespace, @NotNull String key) throws IOException {
        BlobPaths.validateRelativePath(key, "key");
        delegate.delete(qualifyNamespace(namespace), key);
    }

    @Override
    public @NotNull Stream<BlobRef> list(@NotNull String namespace, @NotNull String prefix) throws IOException {
        BlobPaths.validatePrefix(prefix);
        return delegate.list(qualifyNamespace(namespace), prefix);
    }

    private @NotNull String qualifyNamespace(@NotNull String namespace) {
        BlobPaths.validateRelativePath(namespace, "namespace");
        return prefix + namespace;
    }

    private @NotNull BlobRef requireOwned(@NotNull BlobRef ref) {
        BlobPaths.validateRelativePath(ref.key(), "ref.key");
        if (!ref.key().startsWith(prefix)) {
            throw new SecurityException(
                    "BlobRef key escapes extension namespace '" + extensionId.value() + "': " + ref.key());
        }
        return ref;
    }
}
