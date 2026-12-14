package ac.grim.grimac.internal.storage.category;

import ac.grim.grimac.api.storage.category.Capability;
import ac.grim.grimac.api.storage.category.EventStreamCategory;
import ac.grim.grimac.api.storage.kind.EventStream;
import ac.grim.grimac.api.storage.registry.StoreId;
import org.jetbrains.annotations.ApiStatus;
import org.jetbrains.annotations.NotNull;

import java.util.EnumSet;
import java.util.function.Supplier;

/** Concrete {@link EventStreamCategory} produced by store registration. */
@ApiStatus.Internal
public final class EventStreamCategoryImpl<E, R> implements EventStreamCategory<E, R> {

    private final @NotNull String id;
    private final @NotNull StoreId storeId;
    private final @NotNull EventStream<E, R> kind;

    public EventStreamCategoryImpl(@NotNull String id, @NotNull StoreId storeId, @NotNull EventStream<E, R> kind) {
        this.id = id;
        this.storeId = storeId;
        this.kind = kind;
    }

    @Override public @NotNull String id() { return id; }
    @Override public @NotNull EventStream<E, R> kind() { return kind; }
    public @NotNull StoreId storeId() { return storeId; }
    @Override public @NotNull Class<E> eventType() { return kind.eventType(); }
    @Override public @NotNull Supplier<E> newEvent() { return kind.newEvent(); }
    @Override public @NotNull Class<?> queryResultType() { return kind.recordType(); }
    @Override public @NotNull EnumSet<Capability> requiredCapabilities() { return kind.requiredCapabilities(); }
    @Override public String toString() { return storeId.qualified(); }
}
