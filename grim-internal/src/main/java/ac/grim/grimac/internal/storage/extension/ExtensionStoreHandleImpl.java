package ac.grim.grimac.internal.storage.extension;

import ac.grim.grimac.api.storage.backend.Backend;
import ac.grim.grimac.api.storage.blob.BlobStore;
import ac.grim.grimac.api.storage.category.Category;
import ac.grim.grimac.api.storage.category.CounterCategory;
import ac.grim.grimac.api.storage.category.EntityCategory;
import ac.grim.grimac.api.storage.category.EventStreamCategory;
import ac.grim.grimac.api.storage.category.KeyValueScopedCategory;
import ac.grim.grimac.api.storage.extension.ExtensionStoreHandle;
import ac.grim.grimac.api.storage.kind.Counter;
import ac.grim.grimac.api.storage.kind.Entity;
import ac.grim.grimac.api.storage.kind.EventStream;
import ac.grim.grimac.api.storage.kind.KeyValueScoped;
import ac.grim.grimac.api.storage.kind.Operation;
import ac.grim.grimac.api.storage.registry.ExtensionId;
import ac.grim.grimac.api.storage.registry.StoreId;
import ac.grim.grimac.internal.storage.blob.NamespacedBlobStore;
import ac.grim.grimac.internal.storage.core.DataStoreImpl;
import org.jetbrains.annotations.ApiStatus;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletionStage;
import java.util.function.Consumer;

/**
 * Concrete {@link ExtensionStoreHandle} backed by {@link DataStoreImpl}.
 * Namespaces every registered store under {@link ExtensionId}, validates
 * category ownership on every {@link #submit}/{@link #execute}, and wraps any
 * configured {@link BlobStore} in {@link NamespacedBlobStore}.
 */
@ApiStatus.Internal
public final class ExtensionStoreHandleImpl implements ExtensionStoreHandle {

    private final ExtensionId id;
    private final DataStoreImpl store;
    private final @Nullable Backend backend;
    private volatile boolean closed;

    public ExtensionStoreHandleImpl(
            @NotNull ExtensionId id,
            @NotNull DataStoreImpl store,
            @Nullable Backend backend) {
        this.id = id;
        this.store = store;
        this.backend = backend;
    }

    @Override
    public @NotNull ExtensionId id() {
        return id;
    }

    @Override
    @SuppressWarnings("unchecked")
    public <E, R> @NotNull EventStreamCategory<E, R> register(
            @NotNull String localName,
            @NotNull EventStream<E, R> kind) {
        return (EventStreamCategory<E, R>) store.registerStore(storeId(localName), kind, requireBackend(), this);
    }

    @Override
    @SuppressWarnings("unchecked")
    public <ID, E, R> @NotNull EntityCategory<ID, E, R> register(
            @NotNull String localName,
            @NotNull Entity<ID, E, R> kind) {
        return (EntityCategory<ID, E, R>) store.registerStore(storeId(localName), kind, requireBackend(), this);
    }

    @Override
    @SuppressWarnings("unchecked")
    public <S, V> @NotNull KeyValueScopedCategory<S, V> register(
            @NotNull String localName,
            @NotNull KeyValueScoped<S, V> kind) {
        return (KeyValueScopedCategory<S, V>) store.registerStore(storeId(localName), kind, requireBackend(), this);
    }

    @Override
    @SuppressWarnings("unchecked")
    public <K> @NotNull CounterCategory<K> register(
            @NotNull String localName,
            @NotNull Counter<K> kind) {
        return (CounterCategory<K>) store.registerStore(storeId(localName), kind, requireBackend(), this);
    }

    @Override
    public <E> void submit(@NotNull Category<E> category, @NotNull Consumer<E> configurer) {
        requireOwned(category);
        store.submit(category, configurer);
    }

    @Override
    public <R> @NotNull CompletionStage<R> execute(@NotNull Operation<R> op) {
        requireOwned(op.category());
        return store.execute(op);
    }

    @Override
    public void unregister(@NotNull String localName) throws Exception {
        store.unregisterStore(storeId(localName));
    }

    @Override
    public @NotNull Optional<BlobStore> blobStore() {
        requireActive();
        return store.extensionBlobs(this::requireActive).map(raw -> new NamespacedBlobStore(raw, id));
    }

    @Override
    public void requireBackend(@NotNull Set<String> backendIds) {
        if (backendIds.isEmpty()) {
            throw new IllegalArgumentException("requireBackend requires at least one backend id");
        }
        Backend backend = requireBackend();
        Set<String> copy = Set.copyOf(backendIds);
        if (!copy.contains(backend.id())) {
            throw new IllegalStateException("extension '" + id.value() + "' requires backend in " + copy
                    + " but is routed to '" + backend.id() + "'");
        }
    }

    @Override
    public void close() {
        closed = true;
        store.detach(this);
    }

    public void requireActive() {
        if (closed || store.isClosed()) throw new IllegalStateException("Extension storage handle is closed");
    }

    private Backend requireBackend() {
        requireActive();
        if (backend == null) throw new IllegalStateException("No structured backend available for " + id);
        return backend;
    }

    private void requireOwned(@NotNull Category<?> category) {
        requireActive();
        StoreId owner = store.storeIdOf(category);
        if (owner == null || !owner.namespace().equals(id.value())) {
            throw new SecurityException("category '" + category.id()
                    + "' does not belong to extension '" + id.value() + "'");
        }
    }

    private @NotNull StoreId storeId(@NotNull String localName) {
        requireActive();
        return new StoreId(id.value(), localName);
    }
}
