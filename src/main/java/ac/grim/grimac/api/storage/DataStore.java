package ac.grim.grimac.api.storage;

import ac.grim.grimac.api.storage.blob.BlobStore;
import ac.grim.grimac.api.storage.category.Category;
import ac.grim.grimac.api.storage.kind.Operation;
import ac.grim.grimac.api.storage.registry.StoreRegistry;
import org.jetbrains.annotations.ApiStatus;
import org.jetbrains.annotations.NotNull;

import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletionStage;
import java.util.function.Consumer;

/**
 * Top-level storage facade. Built from a {@code DataStoreConfig} by the host
 * platform's wiring code; consumed by core services and extension handles.
 */
@ApiStatus.Experimental
public interface DataStore {

    /**
     * Allocation-free hot-path write. The caller receives a pre-allocated mutable
     * event slot from the ring and populates its fields inside {@code configurer};
     * the ring publishes the slot as soon as the configurer returns. Do not retain
     * a reference to the event past the configurer's return — the slot is recycled
     * for the next publisher.
     * <p>
     * On a full ring the record is dropped and counted; producers never block.
     */
    <E> void submit(@NotNull Category<E> cat, @NotNull Consumer<E> configurer);

    /**
     * Execute a typed {@link Operation} constructed from a per-Kind Category
     * subtype against the routed backend's {@link ac.grim.grimac.api.storage.backend.KindAdapter}.
     */
    <R> @NotNull CompletionStage<R> execute(@NotNull Operation<R> op);

    /** GDPR / player-data erasure across all registered stores carrying player data. */
    @NotNull CompletionStage<DeletionReport> forgetPlayer(@NotNull UUID uuid);

    /** Optional configured {@link BlobStore} for arbitrary streaming binary storage. */
    default @NotNull Optional<BlobStore> blobStore() {
        return Optional.empty();
    }

    /** Registry of stores wired into this {@code DataStore}. */
    @NotNull StoreRegistry registry();

    @NotNull DataStoreMetrics metrics();

    /**
     * Blocks until each category's ring drains or the timeout elapses. Anything
     * left is dropped with a final warn. Called from the host's shutdown path.
     */
    void flushAndClose(long drainTimeoutMs);
}
