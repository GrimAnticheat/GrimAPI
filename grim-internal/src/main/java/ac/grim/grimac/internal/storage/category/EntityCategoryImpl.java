package ac.grim.grimac.internal.storage.category;

import ac.grim.grimac.api.storage.category.Capability;
import ac.grim.grimac.api.storage.category.EntityCategory;
import ac.grim.grimac.api.storage.kind.Entity;
import ac.grim.grimac.api.storage.registry.StoreId;
import org.jetbrains.annotations.ApiStatus;
import org.jetbrains.annotations.NotNull;

import java.util.EnumSet;
import java.util.function.Supplier;

/** Concrete {@link EntityCategory} produced by store registration. */
@ApiStatus.Internal
public final class EntityCategoryImpl<ID, E, R> implements EntityCategory<ID, E, R> {

    private final @NotNull String id;
    private final @NotNull StoreId storeId;
    private final @NotNull Entity<ID, E, R> kind;

    public EntityCategoryImpl(@NotNull String id, @NotNull StoreId storeId, @NotNull Entity<ID, E, R> kind) {
        this.id = id;
        this.storeId = storeId;
        this.kind = kind;
    }

    @Override public @NotNull String id() { return id; }
    @Override public @NotNull Entity<ID, E, R> kind() { return kind; }
    public @NotNull StoreId storeId() { return storeId; }
    @Override public @NotNull Class<E> eventType() { return kind.eventType(); }
    @Override public @NotNull Supplier<E> newEvent() { return kind.newEvent(); }
    @Override public @NotNull Class<?> queryResultType() { return kind.recordType(); }
    @Override public @NotNull EnumSet<Capability> requiredCapabilities() { return kind.requiredCapabilities(); }
    @Override public String toString() { return storeId.qualified(); }
}
