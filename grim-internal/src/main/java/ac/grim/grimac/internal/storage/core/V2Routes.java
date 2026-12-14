package ac.grim.grimac.internal.storage.core;

import ac.grim.grimac.api.storage.backend.Backend;
import ac.grim.grimac.api.storage.backend.KindAdapter;
import ac.grim.grimac.api.storage.category.Category;
import ac.grim.grimac.api.storage.kind.DataKind;
import ac.grim.grimac.api.storage.registry.StoreId;
import org.jetbrains.annotations.ApiStatus;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Immutable snapshot routing table: for each registered {@link Category}, holds
 * its {@link StoreId}, destination {@link Backend}, typed {@link KindAdapter},
 * and {@link DataKind}. Identity-keyed by Category instance; copy-on-write
 * mutators ({@link #withRoute}, {@link #withoutStore}) support dynamic
 * extension registration without locking hot-path reads.
 */
@ApiStatus.Internal
public final class V2Routes {

    private final @NotNull Map<Category<?>, Route<?>> routes;
    private final @NotNull List<Category<?>> orderedCategories;
    private final @NotNull Map<StoreId, Category<?>> categoriesByStoreId;

    private V2Routes(@NotNull IdentityHashMap<Category<?>, Route<?>> routes,
                     @NotNull List<Category<?>> orderedCategories) {
        this.routes = routes;
        this.orderedCategories = List.copyOf(orderedCategories);
        Map<StoreId, Category<?>> byId = new LinkedHashMap<>(orderedCategories.size());
        for (Category<?> cat : orderedCategories) {
            Route<?> r = routes.get(cat);
            Category<?> prev = byId.put(r.storeId(), cat);
            if (prev != null) {
                throw new IllegalStateException("duplicate route registration for storeId " + r.storeId());
            }
        }
        this.categoriesByStoreId = Collections.unmodifiableMap(byId);
    }

    public static @NotNull Builder builder() { return new Builder(); }

    public static @NotNull V2Routes empty() {
        return new V2Routes(new IdentityHashMap<>(), List.of());
    }

    public boolean contains(@NotNull Category<?> category) {
        return routes.containsKey(category);
    }

    @SuppressWarnings("unchecked")
    public <K extends DataKind<?, ?>> @Nullable Route<K> routeFor(@NotNull Category<?> cat) {
        return (Route<K>) routes.get(cat);
    }

    public @Nullable Category<?> categoryFor(@NotNull StoreId storeId) {
        return categoriesByStoreId.get(storeId);
    }

    public @Nullable Route<?> routeFor(@NotNull StoreId storeId) {
        Category<?> cat = categoriesByStoreId.get(storeId);
        return cat == null ? null : routes.get(cat);
    }

    public @NotNull Set<Category<?>> categories() {
        return Collections.unmodifiableSet(routes.keySet());
    }

    public @NotNull Set<StoreId> storeIds() {
        return categoriesByStoreId.keySet();
    }

    /** Distinct backends in deterministic route-registration order. */
    public @NotNull Collection<Backend> allBackends() {
        List<Backend> out = new ArrayList<>();
        for (Category<?> cat : orderedCategories) {
            Backend b = routes.get(cat).backend();
            boolean seen = false;
            for (Backend existing : out) {
                if (existing == b) { seen = true; break; }
            }
            if (!seen) out.add(b);
        }
        return Collections.unmodifiableList(out);
    }

    public boolean isEmpty() { return routes.isEmpty(); }

    /** Returns a new snapshot with the additional route installed. */
    public @NotNull V2Routes withRoute(@NotNull Category<?> category, @NotNull Route<?> route) {
        if (routes.containsKey(category)) {
            throw new IllegalStateException("duplicate route registration for category " + category.id());
        }
        if (categoriesByStoreId.containsKey(route.storeId())) {
            throw new IllegalStateException("duplicate route registration for storeId " + route.storeId());
        }
        IdentityHashMap<Category<?>, Route<?>> copy = new IdentityHashMap<>(routes.size() + 1);
        copy.putAll(routes);
        copy.put(category, route);
        List<Category<?>> order = new ArrayList<>(orderedCategories.size() + 1);
        order.addAll(orderedCategories);
        order.add(category);
        return new V2Routes(copy, order);
    }

    /** Returns a new snapshot with {@code storeId} removed (or {@code this} if absent). */
    public @NotNull V2Routes withoutStore(@NotNull StoreId storeId) {
        Category<?> cat = categoriesByStoreId.get(storeId);
        if (cat == null) return this;
        IdentityHashMap<Category<?>, Route<?>> copy = new IdentityHashMap<>(routes.size());
        copy.putAll(routes);
        copy.remove(cat);
        List<Category<?>> order = new ArrayList<>(orderedCategories.size() - 1);
        for (Category<?> c : orderedCategories) {
            if (c != cat) order.add(c);
        }
        return new V2Routes(copy, order);
    }

    @Override
    public String toString() {
        return String.valueOf(routes.size());
    }

    public record Route<K extends DataKind<?, ?>>(
            @NotNull StoreId storeId,
            @NotNull Backend backend,
            @NotNull KindAdapter<K> adapter,
            @NotNull K kind) {
    }

    public static final class Builder {
        private final Map<Category<?>, Route<?>> routes = new IdentityHashMap<>();
        private final List<Category<?>> order = new ArrayList<>();
        private final Map<StoreId, Category<?>> byStoreId = new LinkedHashMap<>();

        @SuppressWarnings({"unchecked", "rawtypes"})
        public <E, R, K extends DataKind<E, R>> @NotNull Builder register(
                @NotNull Category<E> category,
                @NotNull StoreId storeId,
                @NotNull K kind,
                @NotNull Backend backend) {
            KindAdapter<K> adapter = (KindAdapter<K>) backend.adapterFor(kind).orElseThrow(
                () -> new IllegalArgumentException(
                    "backend " + backend.id() + " does not advertise an adapter for kind " + kind.name()));
            return registerPrepared(category, storeId, kind, backend, adapter);
        }

        <E, R, K extends DataKind<E, R>> Builder registerPrepared(
                Category<E> category, StoreId storeId, K kind, Backend backend, KindAdapter<K> adapter) {
            if (routes.containsKey(category)) {
                Route<?> existing = routes.get(category);
                throw new IllegalStateException(
                    "duplicate route registration for category " + category.id()
                        + " (existing: storeId=" + existing.storeId() + " kind=" + existing.kind().name()
                        + " backend=" + existing.backend().id() + "; attempted: storeId=" + storeId
                        + " kind=" + kind.name() + " backend=" + backend.id()
                        + ") — two backends claiming the same category is a wiring bug");
            }
            if (byStoreId.containsKey(storeId)) {
                throw new IllegalStateException(
                    "duplicate route registration for storeId " + storeId
                        + " (already bound to category " + byStoreId.get(storeId).id() + ")");
            }
            routes.put(category, new Route(storeId, backend, adapter, kind));
            order.add(category);
            byStoreId.put(storeId, category);
            return this;
        }

        public @NotNull V2Routes build() {
            IdentityHashMap<Category<?>, Route<?>> snapshot = new IdentityHashMap<>(routes.size());
            snapshot.putAll(routes);
            return new V2Routes(snapshot, order);
        }
    }
}
