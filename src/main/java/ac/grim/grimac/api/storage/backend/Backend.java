package ac.grim.grimac.api.storage.backend;

import ac.grim.grimac.api.storage.category.Capability;
import ac.grim.grimac.api.storage.category.Category;
import ac.grim.grimac.api.storage.instance.ServerOwnershipAdapter;
import ac.grim.grimac.api.storage.kind.DataKind;
import org.jetbrains.annotations.ApiStatus;
import org.jetbrains.annotations.NotNull;

import java.util.EnumSet;
import java.util.Optional;

/**
 * Storage-engine SPI. Owns connection lifecycle and capability advertisement;
 * per-Kind work is delegated to {@link KindAdapter}.
 */
@ApiStatus.Experimental
public interface Backend {

    @NotNull String id();

    @NotNull ApiVersion apiVersion();

    @NotNull EnumSet<Capability> capabilities();

    void init(@NotNull BackendContext ctx) throws BackendException;

    void flush() throws BackendException;

    void close() throws BackendException;

    /**
     * Adapter for the given Kind, or empty if this backend does not host
     * that Kind. Called once per registered category; the result is cached
     * by the routing layer.
     */
    <K extends DataKind<?, ?>> @NotNull Optional<KindAdapter<K>> adapterFor(@NotNull K kind);

    /**
     * Optional authoritative ownership primitive used to prevent multiple live
     * JVMs with the same persistent server UUID from writing to the same
     * backing store.
     */
    default @NotNull Optional<ServerOwnershipAdapter> ownershipAdapter() {
        return Optional.empty();
    }

    /**
     * Returns the underlying client for host maintenance operations such as
     * history migration and catalog repair. Extension handles expose only scoped operations.
     */
    <X> @NotNull Optional<X> unwrap(@NotNull Class<X> type);

    /**
     * How many consumer threads the ring should allocate for writes to the
     * given category on this backend. Backends with single-writer constraints
     * (SQLite) return 1. Default is 1.
     */
    default int writerThreads(@NotNull Category<?> category) {
        return 1;
    }
}
