package ac.grim.grimac.internal.storage.category;

import ac.grim.grimac.api.storage.category.Capability;
import ac.grim.grimac.api.storage.category.CounterCategory;
import ac.grim.grimac.api.storage.kind.Counter;
import ac.grim.grimac.api.storage.kind.CounterEvent;
import ac.grim.grimac.api.storage.registry.StoreId;
import org.jetbrains.annotations.ApiStatus;
import org.jetbrains.annotations.NotNull;

import java.util.EnumSet;
import java.util.function.Supplier;

/** Concrete {@link CounterCategory} produced by store registration. */
@ApiStatus.Internal
public final class CounterCategoryImpl<K> implements CounterCategory<K> {

    private final @NotNull String id;
    private final @NotNull StoreId storeId;
    private final @NotNull Counter<K> kind;

    public CounterCategoryImpl(@NotNull String id, @NotNull StoreId storeId, @NotNull Counter<K> kind) {
        this.id = id;
        this.storeId = storeId;
        this.kind = kind;
    }

    @Override public @NotNull String id() { return id; }
    @Override public @NotNull Counter<K> kind() { return kind; }
    public @NotNull StoreId storeId() { return storeId; }
    @Override public @NotNull Class<CounterEvent<K>> eventType() { return kind.eventType(); }
    @Override public @NotNull Supplier<CounterEvent<K>> newEvent() { return CounterEvent::new; }
    @Override public @NotNull Class<?> queryResultType() { return Long.class; }
    @Override public @NotNull EnumSet<Capability> requiredCapabilities() { return kind.requiredCapabilities(); }
    @Override public String toString() { return storeId.qualified(); }
}
