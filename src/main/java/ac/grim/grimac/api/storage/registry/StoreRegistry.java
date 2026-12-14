package ac.grim.grimac.api.storage.registry;

import ac.grim.grimac.api.storage.kind.DataKind;
import org.jetbrains.annotations.ApiStatus;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.util.Set;

/**
 * Read-only catalog of every registered store known to the {@code DataStore}.
 * Extensions mutate their own namespaced stores exclusively through
 * {@link ac.grim.grimac.api.storage.extension.ExtensionStoreHandle}; this view
 * exposes introspection without allowing cross-namespace modification.
 */
@ApiStatus.Experimental
public interface StoreRegistry {

    /** All store ids currently registered. */
    @NotNull Set<StoreId> ids();

    /** The Kind for the given store, or {@code null} if not registered. */
    @Nullable DataKind<?, ?> kindOf(@NotNull StoreId id);
}
