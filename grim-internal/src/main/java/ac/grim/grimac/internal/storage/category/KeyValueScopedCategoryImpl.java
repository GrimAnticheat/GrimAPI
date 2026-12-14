package ac.grim.grimac.internal.storage.category;

import ac.grim.grimac.api.storage.category.Capability;
import ac.grim.grimac.api.storage.category.KeyValueScopedCategory;
import ac.grim.grimac.api.storage.kind.KeyValueEvent;
import ac.grim.grimac.api.storage.kind.KeyValueScoped;
import ac.grim.grimac.api.storage.registry.StoreId;
import org.jetbrains.annotations.ApiStatus;
import org.jetbrains.annotations.NotNull;

import java.util.EnumSet;
import java.util.function.Supplier;

/** Concrete {@link KeyValueScopedCategory} produced by store registration. */
@ApiStatus.Internal
public final class KeyValueScopedCategoryImpl<S, V> implements KeyValueScopedCategory<S, V> {

    private final @NotNull String id;
    private final @NotNull StoreId storeId;
    private final @NotNull KeyValueScoped<S, V> kind;

    public KeyValueScopedCategoryImpl(@NotNull String id, @NotNull StoreId storeId, @NotNull KeyValueScoped<S, V> kind) {
        this.id = id;
        this.storeId = storeId;
        this.kind = kind;
    }

    @Override public @NotNull String id() { return id; }
    @Override public @NotNull KeyValueScoped<S, V> kind() { return kind; }
    public @NotNull StoreId storeId() { return storeId; }
    @Override public @NotNull Class<KeyValueEvent<S, V>> eventType() { return kind.eventType(); }
    @Override public @NotNull Supplier<KeyValueEvent<S, V>> newEvent() { return KeyValueEvent::new; }
    @Override public @NotNull Class<?> queryResultType() { return kind.valueType(); }
    @Override public @NotNull EnumSet<Capability> requiredCapabilities() { return kind.requiredCapabilities(); }
    @Override public String toString() { return storeId.qualified(); }
}
