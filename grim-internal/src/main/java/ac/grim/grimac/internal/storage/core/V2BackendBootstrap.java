package ac.grim.grimac.internal.storage.core;

import ac.grim.grimac.api.storage.backend.Backend;
import ac.grim.grimac.api.storage.backend.KindAdapter;
import ac.grim.grimac.api.storage.category.Capability;
import ac.grim.grimac.api.storage.category.Category;
import ac.grim.grimac.api.storage.kind.Counter;
import ac.grim.grimac.api.storage.kind.DataKind;
import ac.grim.grimac.api.storage.kind.Entity;
import ac.grim.grimac.api.storage.kind.EventStream;
import ac.grim.grimac.api.storage.kind.KeyValueScoped;
import ac.grim.grimac.api.storage.registry.Migration;
import ac.grim.grimac.api.storage.registry.MigrationContext;
import ac.grim.grimac.api.storage.registry.StoreId;
import org.jetbrains.annotations.ApiStatus;
import org.jetbrains.annotations.NotNull;

import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * One-shot startup helper that {@code ensureStore}s + runs migrations for
 * a set of {@link DataKind} bindings against one {@link Backend}, then
 * appends the wired routes into a caller-supplied {@link V2Routes.Builder}.
 *
 * <p>Intended to be called from the plugin's storage-lifecycle layer
 * (Grim's {@code DataStoreLifecycle}) once per backend. For multi-backend
 * setups, call {@link #install} once per backend with the same builder;
 * {@link V2Routes.Builder#build()} at the end produces the merged routes
 * ready for {@code DataStoreImpl.withV2Routes}.
 *
 * <p><strong>Failure semantics — fail-closed per binding.</strong>
 * <ul>
 *   <li>Adapter-lookup failures (backend doesn't host the kind) → record +
 *       skip binding (no migrations, no route).</li>
 *   <li>Type-compatibility check ({@code kind.eventType().isAssignableFrom(category.eventType())}
 *       and {@code category.queryResultType() == kind.recordType()}, with
 *       {@link KeyValueScoped} exempted from recordType equality since it
 *       exposes raw value types) → record + skip binding. Catches misrouted
 *       bindings at startup rather than at first dispatch.</li>
 *   <li>{@code ensureStore} failures → record + skip binding. ensureStore
 *       is a precondition for usable storage; without it no migrations
 *       should run and no reads will work.</li>
 *   <li>Migration failures → record, break out of the migration loop for
 *       this binding, AND do NOT register the route. Running 2→3 after
 *       1→2 failed is unsafe (later migrations assume earlier ones
 *       succeeded), and a route to un-migrated data silently dispatches
 *       reads against the wrong physical layout. Fail-closed is the only
 *       safe default.</li>
 * </ul>
 * The caller MAY still inspect {@link Result#failures} to decide whether
 * to abort startup entirely, but the bootstrap will not leave dangerous
 * routes installed regardless of the caller's policy.
 *
 * <p>Stateless; safe to call multiple times against the same backend (each
 * call appends new routes — ensureStore and migrations are idempotent by
 * contract).
 */
@ApiStatus.Internal
public final class V2BackendBootstrap {

    private V2BackendBootstrap() {}

    /**
     * One wiring entry: which Category to register, which physical
     * store to target, and the Kind that defines the schema + migrations.
     * Held as a record so callers can build the input map declaratively.
     */
    public record Binding<K extends DataKind<?, ?>>(
        @NotNull StoreId storeId,
        @NotNull K kind) {
    }

    /**
     * Per-install summary. {@code failures} captures partial failures so
     * the caller can log + decide whether to abort. The caller-supplied
     * builder is mutated in-place with the successfully-wired routes;
     * {@link V2Routes.Builder#build()} is the caller's responsibility so
     * a multi-backend cutover can use one builder across many install
     * calls.
     */
    public record Result(@NotNull List<String> failures) {
        public boolean ok() { return failures.isEmpty(); }
    }

    /**
     * Run the bootstrap pass for one backend, appending routes into
     * {@code routesBuilder}.
     *
     * @param bindings       identity-keyed (Category → Binding) map. Caller is
     *                       responsible for using the SAME Category instances
     *                       downstream consumers will pass to
     *                       {@code DataStoreImpl.execute(Operation)} — route
     *                       lookup is identity-keyed.
     * @param backend        already-initialized backend (caller called
     *                       {@code backend.init(ctx)} before this).
     * @param migrationCtx   backend-specific MigrationContext (e.g.
     *                       {@code MongoMigrationContext} wrapping a
     *                       {@code MongoDatabase}).
     * @param routesBuilder  mutated in-place with each successfully wired binding.
     * @param logger         receives INFO summaries, FINE per-migration steps,
     *                       and WARNINGs for skipped/failed bindings.
     */
    @SuppressWarnings({"unchecked", "rawtypes"})
    public static @NotNull Result install(
        @NotNull Map<Category<?>, Binding<?>> bindings,
        @NotNull Backend backend,
        @NotNull MigrationContext migrationCtx,
        @NotNull V2Routes.Builder routesBuilder,
        @NotNull Logger logger) {

        List<String> failures = new ArrayList<>();

        for (Map.Entry<Category<?>, Binding<?>> entry : bindings.entrySet()) {
            Category<?> category = entry.getKey();
            Binding<?> binding = entry.getValue();
            DataKind kind = binding.kind();
            StoreId storeId = binding.storeId();

            // Layer 1: event + record type compatibility.
            //   - Event check uses isAssignableFrom so subclassed events
            //     (e.g. SettingEvent extends KeyValueEvent) match their
            //     Kind's base event type.
            //   - Record check exempts KeyValueScoped because KV categories
            //     expose raw entry values (Optional<V> / Map<String, V>)
            //     rather than KeyValueRecord.
            boolean eventOk = kind.eventType().isAssignableFrom(category.eventType());
            boolean recordOk = (kind instanceof KeyValueScoped<?, ?>)
                || category.queryResultType() == kind.recordType();
            if (!eventOk || !recordOk) {
                failures.add("type mismatch: category " + category.id() + " (event="
                    + category.eventType().getSimpleName() + ", queryResult="
                    + category.queryResultType().getSimpleName() + ") does not match kind "
                    + kind.name() + " (event=" + kind.eventType().getSimpleName()
                    + ", record=" + kind.recordType().getSimpleName() + ")");
                logger.warning(() -> "[v2-bootstrap] " + category.id() + " ↔ " + kind.name()
                    + " type mismatch — skipping binding");
                continue;
            }

            // Layer 2: Kind family matches the category's required family capability.
            Capability expectedFamily = familyCapability(kind);
            if (!category.requiredCapabilities().contains(expectedFamily)) {
                failures.add("kind family mismatch: category " + category.id()
                    + " requires " + category.requiredCapabilities() + " but kind "
                    + kind.name() + " belongs to " + expectedFamily);
                logger.warning(() -> "[v2-bootstrap] " + category.id() + " ↔ " + kind.name()
                    + " kind-family mismatch — skipping binding");
                continue;
            }

            EnumSet<Capability> missingCaps = EnumSet.copyOf(kind.requiredCapabilities());
            missingCaps.removeAll(backend.capabilities());
            if (!missingCaps.isEmpty()) {
                failures.add("backend " + backend.id() + " lacks required capabilities "
                    + missingCaps + " for " + storeId);
                logger.warning(() -> "[v2-bootstrap] backend " + backend.id()
                    + " lacks capabilities " + missingCaps + " for " + storeId + " — skipping binding");
                continue;
            }

            KindAdapter adapter;
            try {
                adapter = (KindAdapter) backend.adapterFor(kind).orElseThrow(
                    () -> new IllegalStateException("backend " + backend.id()
                        + " does not advertise an adapter for kind " + kind.name()));
            } catch (Exception e) {
                failures.add("adapterFor " + kind.name() + " on " + backend.id() + ": " + e.getMessage());
                logger.log(Level.WARNING,
                    "[v2-bootstrap] adapterFor " + kind.name() + " on " + backend.id() + " failed", e);
                continue;
            }

            try {
                adapter.ensureStore(storeId, kind);
            } catch (Exception e) {
                failures.add("ensureStore " + kind.name() + " on " + storeId + ": " + e.getMessage());
                logger.log(Level.WARNING,
                    "[v2-bootstrap] ensureStore " + kind.name() + " on " + storeId + " failed", e);
                // No migrations + no route when ensureStore fails — the
                // store isn't usable.
                continue;
            }

            List<Migration> migs = adapter.migrations(kind);
            logger.info(() -> "[v2-bootstrap] " + storeId + " (" + kind.name() + "): "
                + migs.size() + " migration(s)");
            boolean migrationFailed = false;
            for (Migration m : migs) {
                try {
                    logger.fine(() -> "[v2-bootstrap]   apply " + m.getClass().getSimpleName()
                        + " " + m.fromVersion() + " → " + m.toVersion());
                    m.apply(migrationCtx, storeId, kind);
                    logger.fine(() -> "[v2-bootstrap]   OK    " + m.getClass().getSimpleName());
                } catch (Exception e) {
                    failures.add("migration " + m.getClass().getSimpleName()
                        + " on " + storeId + ": " + e.getMessage());
                    logger.log(Level.WARNING,
                        "[v2-bootstrap] migration " + m.getClass().getSimpleName()
                            + " on " + storeId + " FAILED — stopping migration chain for binding,"
                            + " not registering route", e);
                    // Stop running later migrations: 2→3 after 1→2
                    // failed is unsafe because later migrations assume
                    // earlier ones succeeded.
                    migrationFailed = true;
                    break;
                }
            }

            if (migrationFailed) {
                // Fail-closed: do NOT register a route to un-migrated
                // data. A registered route silently dispatches reads
                // against the wrong physical layout (subtype-0 vs -4
                // UUIDs; v6 flat fields vs v7 meta-nested fields).
                continue;
            }

            routesBuilder.registerPrepared((Category) category, storeId, kind, backend, adapter);
        }

        return new Result(failures);
    }

    private static @NotNull Capability familyCapability(@NotNull DataKind<?, ?> kind) {
        if (kind instanceof EventStream<?, ?>) return Capability.KIND_EVENT_STREAM;
        if (kind instanceof Entity<?, ?, ?>) return Capability.KIND_ENTITY;
        if (kind instanceof KeyValueScoped<?, ?>) return Capability.KIND_KV_SCOPED;
        if (kind instanceof Counter<?>) return Capability.KIND_COUNTER;
        throw new IllegalArgumentException("unknown DataKind: " + kind.getClass().getName());
    }
}
