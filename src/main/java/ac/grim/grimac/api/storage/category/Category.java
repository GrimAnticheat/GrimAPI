package ac.grim.grimac.api.storage.category;

import org.jetbrains.annotations.ApiStatus;
import org.jetbrains.annotations.NotNull;

import java.util.EnumSet;
import java.util.function.Supplier;

/**
 * Identity for a class of records flowing through the data store. The generic
 * parameter {@code E} names the mutable <em>event</em> type published on the
 * Disruptor write path; the corresponding immutable read-side DTO is declared
 * separately via {@link #queryResultType()} and flows through typed
 * {@link ac.grim.grimac.api.storage.kind.Operation}s.
 */
@ApiStatus.Experimental
public interface Category<E> {

    @NotNull String id();

    /** Concrete event class stored in the ring for this category. */
    @NotNull Class<E> eventType();

    /** Factory for pre-allocating ring slots. Called once per slot at startup. */
    @NotNull Supplier<E> newEvent();

    /** Immutable read-side DTO type materialised by storage operations. */
    @NotNull Class<?> queryResultType();

    @NotNull EnumSet<Capability> requiredCapabilities();
}
