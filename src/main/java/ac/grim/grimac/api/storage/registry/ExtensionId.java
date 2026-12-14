package ac.grim.grimac.api.storage.registry;

import org.jetbrains.annotations.ApiStatus;
import org.jetbrains.annotations.NotNull;

/**
 * Stable identifier for an extension. Must match the extension's {@code plugin.yml} id;
 * used as the namespace for every store and blob prefix the extension registers.
 */
@ApiStatus.Experimental
public record ExtensionId(@NotNull String value) {

    public ExtensionId {
        if (value == null || value.isEmpty()) throw new IllegalArgumentException("value");
        if (!StoreId.isLegal(value)) throw new IllegalArgumentException("extension id not [a-zA-Z0-9_-]: " + value);
        if (StoreId.GRIM_NAMESPACE.equalsIgnoreCase(value)) {
            throw new IllegalArgumentException("extension id '" + value + "' is reserved");
        }
    }

    @Override
    public String toString() {
        return value;
    }
}
