package ac.grim.grimac.api.storage.extension;

import ac.grim.grimac.api.storage.blob.BlobStore;
import ac.grim.grimac.api.storage.category.Category;
import ac.grim.grimac.api.storage.category.CounterCategory;
import ac.grim.grimac.api.storage.category.EntityCategory;
import ac.grim.grimac.api.storage.category.EventStreamCategory;
import ac.grim.grimac.api.storage.category.KeyValueScopedCategory;
import ac.grim.grimac.api.storage.codec.Codecs;
import ac.grim.grimac.api.storage.event.BinaryEvent;
import ac.grim.grimac.api.storage.kind.Counter;
import ac.grim.grimac.api.storage.kind.Entity;
import ac.grim.grimac.api.storage.kind.EventStream;
import ac.grim.grimac.api.storage.kind.Granularity;
import ac.grim.grimac.api.storage.kind.KeyValueScoped;
import ac.grim.grimac.api.storage.kind.Operation;
import ac.grim.grimac.api.storage.model.BinaryRecord;
import ac.grim.grimac.api.storage.registry.ExtensionId;
import org.jetbrains.annotations.ApiStatus;
import org.jetbrains.annotations.NotNull;

import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletionStage;
import java.util.function.Consumer;

/**
 * Per-extension handle to the {@link ac.grim.grimac.api.storage.DataStore}.
 * Every store, operation, and blob accessed through this handle is physically
 * isolated under the extension's {@link #id()}; cross-extension access is
 * rejected with {@link SecurityException}.
 */
@ApiStatus.Experimental
public interface ExtensionStoreHandle extends AutoCloseable {

    @NotNull ExtensionId id();

    <E, R> @NotNull EventStreamCategory<E, R> register(@NotNull String localName, @NotNull EventStream<E, R> kind);

    <ID, E, R> @NotNull EntityCategory<ID, E, R> register(@NotNull String localName, @NotNull Entity<ID, E, R> kind);

    <S, V> @NotNull KeyValueScopedCategory<S, V> register(@NotNull String localName, @NotNull KeyValueScoped<S, V> kind);

    <K> @NotNull CounterCategory<K> register(@NotNull String localName, @NotNull Counter<K> kind);

    /**
     * Submits a write event to a category owned by this extension. Throws
     * {@link SecurityException} if {@code category} belongs to another
     * namespace or a built-in Grim store.
     */
    <E> void submit(@NotNull Category<E> category, @NotNull Consumer<E> configurer);

    /**
     * Executes a typed {@link Operation} against a category owned by this
     * extension. Throws {@link SecurityException} if {@code op.category()}
     * belongs to another namespace or a built-in Grim store.
     */
    <R> @NotNull CompletionStage<R> execute(@NotNull Operation<R> op);

    /**
     * Unregisters and drops a store previously registered under
     * {@code localName} in this extension's namespace.
     */
    void unregister(@NotNull String localName) throws Exception;

    /**
     * Convenience 1-line store for arbitrary {@code byte[]} values keyed by
     * {@code (scope, scopeKey, key)}. Built directly on {@link KeyValueScoped}.
     */
    default @NotNull KeyValueScopedCategory<String, byte[]> registerBytes(@NotNull String localName) {
        return register(localName, KeyValueScoped.<String, byte[]>builder()
                .name(localName)
                .scope(String.class)
                .value(byte[].class, Codecs.opaqueBytes())
                .build());
    }

    /**
     * Convenience 1-line store for arbitrary UTF-8 {@code String} values keyed by
     * {@code (scope, scopeKey, key)}. Built directly on {@link KeyValueScoped}.
     */
    default @NotNull KeyValueScopedCategory<String, String> registerStrings(@NotNull String localName) {
        return register(localName, KeyValueScoped.<String, String>builder()
                .name(localName)
                .scope(String.class)
                .value(String.class, Codecs.utf8String())
                .build());
    }

    /**
     * Convenience 1-line append-only binary stream carrying
     * {@code (id, partitionKey, occurredEpochMs, payload)} with time-range,
     * partition paging, counts, and retention. Built directly on {@link EventStream}.
     */
    default @NotNull EventStreamCategory<BinaryEvent, BinaryRecord> registerBinaryStream(@NotNull String localName) {
        return register(localName, EventStream.<BinaryEvent, BinaryRecord>builder()
                .name(localName)
                .event(BinaryEvent.class, BinaryEvent::new)
                .record(BinaryRecord.class)
                .codec(Codecs.of(BinaryRecord.class))
                .eventToRecord(e -> new BinaryRecord(
                        e.id() != null ? e.id() : BinaryEvent.nextId(),
                        Objects.requireNonNull(e.partitionKey(), "BinaryEvent.partitionKey must be set"),
                        e.occurredEpochMs(),
                        e.payload()))
                .timestamp("occurred_at")
                .partition("partition_key")
                .granularity(Granularity.SECONDS)
                .build());
    }

    /**
     * Extension-namespaced view of the configured {@link BlobStore}
     * (automatically prefixes namespaces with {@code ext/<id>/} and rejects
     * cross-extension {@link ac.grim.grimac.api.storage.blob.BlobRef} access).
     */
    @NotNull Optional<BlobStore> blobStore();

    /** Check whether the routed backend is supported. This grants no direct database access. */
    void requireBackend(@NotNull Set<String> backendIds);

    /**
     * Revoke this handle and its cached blob views when the extension unloads.
     * Stored data survives a reload. Blob namespaces are independent of typed stores.
     */
    @Override
    void close();
}
