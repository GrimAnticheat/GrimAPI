package ac.grim.grimac.api.storage.category;

import ac.grim.grimac.api.storage.codec.Codecs;
import ac.grim.grimac.api.storage.event.CheckCatalogEvent;
import ac.grim.grimac.api.storage.event.PlayerIdentityEvent;
import ac.grim.grimac.api.storage.event.ServerStartupEvent;
import ac.grim.grimac.api.storage.event.SessionEvent;
import ac.grim.grimac.api.storage.event.SettingEvent;
import ac.grim.grimac.api.storage.event.VerboseSchemaEvent;
import ac.grim.grimac.api.storage.event.ViolationEvent;
import ac.grim.grimac.api.storage.kind.DataKind;
import ac.grim.grimac.api.storage.kind.Entity;
import ac.grim.grimac.api.storage.kind.EventStream;
import ac.grim.grimac.api.storage.kind.Granularity;
import ac.grim.grimac.api.storage.kind.IndexSpec;
import ac.grim.grimac.api.storage.kind.KeyValueEvent;
import ac.grim.grimac.api.storage.kind.KeyValueScoped;
import ac.grim.grimac.api.storage.model.CheckCatalogRecord;
import ac.grim.grimac.api.storage.model.PlayerIdentity;
import ac.grim.grimac.api.storage.model.ServerStartupRecord;
import ac.grim.grimac.api.storage.model.SessionRecord;
import ac.grim.grimac.api.storage.model.SettingScope;
import ac.grim.grimac.api.storage.model.VerboseSchemaRecord;
import ac.grim.grimac.api.storage.model.ViolationRecord;
import ac.grim.grimac.api.storage.registry.StoreId;
import org.jetbrains.annotations.ApiStatus;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.util.EnumSet;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.function.Supplier;

/**
 * Built-in Grim core stores: typed {@link Category} singletons paired with
 * their canonical {@link StoreId} and lazy {@link DataKind} declarations.
 */
@ApiStatus.Experimental
public final class BuiltinStores {

    public static final StoreId VIOLATIONS_ID = StoreId.grim("grim_violations");
    public static final StoreId SESSIONS_ID = StoreId.grim("grim_sessions");
    public static final StoreId SERVER_STARTUPS_ID = StoreId.grim("server_startups");
    public static final StoreId VERBOSE_SCHEMAS_ID = StoreId.grim("verbose_schemas");
    public static final StoreId CHECK_CATALOG_ID = StoreId.grim("grim_checks");
    public static final StoreId PLAYER_IDENTITIES_ID = StoreId.grim("grim_players");
    public static final StoreId SETTINGS_ID = StoreId.grim("grim_settings");

    public static final EventStreamCategory<ViolationEvent, ViolationRecord> VIOLATIONS =
            new LazyEventStream<>(
                    "violation",
                    VIOLATIONS_ID,
                    ViolationEvent.class,
                    ViolationEvent::new,
                    ViolationRecord.class,
                    () -> EventStream.<ViolationEvent, ViolationRecord>builder()
                            .name("violations")
                            .event(ViolationEvent.class, ViolationEvent::new)
                            .record(ViolationRecord.class)
                            .codec(Codecs.of(ViolationRecord.class))
                            .eventToRecord(e -> new ViolationRecord(
                                    Objects.requireNonNull(e.id(), "ViolationEvent.id must be set before submit"),
                                    e.sessionId(),
                                    e.playerUuid(),
                                    e.checkId(),
                                    e.vl(),
                                    e.occurredEpochMs(),
                                    e.verboseData(),
                                    e.verboseFormat()))
                            .timestamp("occurred_at")
                            .partition("session_id", "player_uuid", "check_id")
                            .granularity(Granularity.SECONDS)
                            .build());

    public static final EntityCategory<UUID, SessionEvent, SessionRecord> SESSIONS =
            new LazyEntity<>(
                    "session",
                    SESSIONS_ID,
                    SessionEvent.class,
                    SessionEvent::new,
                    SessionRecord.class,
                    () -> Entity.<UUID, SessionEvent, SessionRecord>builder()
                            .name("sessions")
                            .event(SessionEvent.class, SessionEvent::new)
                            .record(SessionRecord.class)
                            .codec(Codecs.of(SessionRecord.class))
                            .eventToRecord(e -> new SessionRecord(
                                    e.sessionId(),
                                    e.playerUuid(),
                                    e.serverName(),
                                    e.startedEpochMs(),
                                    e.lastActivityEpochMs(),
                                    e.closedAtEpochMs(),
                                    e.grimVersion(),
                                    e.clientBrand(),
                                    e.clientVersion(),
                                    e.serverVersionString(),
                                    e.instanceId(),
                                    e.startupId()))
                            .id(UUID.class, SessionRecord::sessionId)
                            .secondaryIndex(IndexSpec.of("by_player_started", "player_uuid", "-started_at"))
                            .secondaryIndex(IndexSpec.of("by_startup_open", "startup_id", "closed_at"))
                            .secondaryIndex(IndexSpec.of("by_started", "-started_at"))
                            .build());

    public static final EntityCategory<UUID, ServerStartupEvent, ServerStartupRecord> SERVER_STARTUPS =
            new LazyEntity<>(
                    "server-startup",
                    SERVER_STARTUPS_ID,
                    ServerStartupEvent.class,
                    ServerStartupEvent::new,
                    ServerStartupRecord.class,
                    () -> Entity.<UUID, ServerStartupEvent, ServerStartupRecord>builder()
                            .name("server_startups")
                            .event(ServerStartupEvent.class, ServerStartupEvent::new)
                            .record(ServerStartupRecord.class)
                            .codec(Codecs.of(ServerStartupRecord.class))
                            .eventToRecord(e -> {
                                UUID startupId = e.startupId();
                                UUID instanceId = e.instanceId();
                                String name = e.serverName();
                                if (startupId == null) throw new IllegalStateException("ServerStartupEvent.startupId must be set before submit");
                                if (instanceId == null) throw new IllegalStateException("ServerStartupEvent.instanceId must be set before submit");
                                if (name == null) throw new IllegalStateException("ServerStartupEvent.serverName must be set before submit");
                                return new ServerStartupRecord(
                                        startupId,
                                        instanceId,
                                        name,
                                        e.grimVersion(),
                                        e.serverVersionString(),
                                        e.hostname(),
                                        e.startedEpochMs(),
                                        e.lastHeartbeatEpochMs(),
                                        e.closedAtEpochMs(),
                                        e.closeReason(),
                                        e.verboseManifest());
                            })
                            .id(UUID.class, ServerStartupRecord::startupId)
                            .secondaryIndex(IndexSpec.of("by_instance_open", "instance_id", "closed_at"))
                            .secondaryIndex(IndexSpec.of("by_open_heartbeat", "closed_at", "last_heartbeat"))
                            .secondaryIndex(IndexSpec.of("by_server_name", "server_name"))
                            .build());

    public static final EntityCategory<String, VerboseSchemaEvent, VerboseSchemaRecord> VERBOSE_SCHEMAS =
            new LazyEntity<>(
                    "verbose-schema",
                    VERBOSE_SCHEMAS_ID,
                    VerboseSchemaEvent.class,
                    VerboseSchemaEvent::new,
                    VerboseSchemaRecord.class,
                    () -> Entity.<String, VerboseSchemaEvent, VerboseSchemaRecord>builder()
                            .name("verbose_schemas")
                            .event(VerboseSchemaEvent.class, VerboseSchemaEvent::new)
                            .record(VerboseSchemaRecord.class)
                            .codec(Codecs.of(VerboseSchemaRecord.class))
                            .eventToRecord(e -> {
                                String key = e.schemaKey();
                                byte[] layout = e.layout();
                                if (key == null) throw new IllegalStateException("VerboseSchemaEvent.schemaKey must be set before submit");
                                if (e.version() < 1) throw new IllegalStateException("VerboseSchemaEvent.version must be positive before submit");
                                if (layout == null) throw new IllegalStateException("VerboseSchemaEvent.layout must be set before submit");
                                return new VerboseSchemaRecord(
                                        key,
                                        e.flavor(),
                                        e.checkId(),
                                        e.version(),
                                        layout,
                                        e.introducedAt());
                            })
                            .id(String.class, VerboseSchemaRecord::schemaKey)
                            .secondaryIndex(IndexSpec.of("by_flavor", "flavor"))
                            .secondaryIndex(IndexSpec.of("by_check_id", "check_id"))
                            .build());

    public static final EntityCategory<String, CheckCatalogEvent, CheckCatalogRecord> CHECK_CATALOG =
            new LazyEntity<>(
                    "check-catalog",
                    CHECK_CATALOG_ID,
                    CheckCatalogEvent.class,
                    CheckCatalogEvent::new,
                    CheckCatalogRecord.class,
                    () -> Entity.<String, CheckCatalogEvent, CheckCatalogRecord>builder()
                            .name("checks")
                            .event(CheckCatalogEvent.class, CheckCatalogEvent::new)
                            .record(CheckCatalogRecord.class)
                            .codec(Codecs.of(CheckCatalogRecord.class))
                            .eventToRecord(e -> {
                                String key = e.stableKey();
                                if (key == null) throw new IllegalStateException("CheckCatalogEvent.stableKey must be set before submit");
                                return new CheckCatalogRecord(
                                        key,
                                        e.checkId(),
                                        e.display(),
                                        e.description(),
                                        e.introducedVersion(),
                                        e.introducedAt());
                            })
                            .id(String.class, CheckCatalogRecord::stableKey)
                            .secondaryIndex(IndexSpec.unique("by_check_id", "check_id"))
                            .build());

    public static final EntityCategory<UUID, PlayerIdentityEvent, PlayerIdentity> PLAYER_IDENTITIES =
            new LazyEntity<>(
                    "player-identity",
                    PLAYER_IDENTITIES_ID,
                    PlayerIdentityEvent.class,
                    PlayerIdentityEvent::new,
                    PlayerIdentity.class,
                    () -> Entity.<UUID, PlayerIdentityEvent, PlayerIdentity>builder()
                            .name("players")
                            .event(PlayerIdentityEvent.class, PlayerIdentityEvent::new)
                            .record(PlayerIdentity.class)
                            .codec(Codecs.of(PlayerIdentity.class))
                            .eventToRecord(e -> new PlayerIdentity(
                                    e.uuid(),
                                    e.currentName(),
                                    e.firstSeenEpochMs(),
                                    e.lastSeenEpochMs()))
                            .id(UUID.class, PlayerIdentity::uuid)
                            .secondaryIndex(new IndexSpec("by_name", List.of("current_name"), false, true))
                            .build());

    public static final KeyValueScopedCategory<SettingScope, byte[]> SETTINGS =
            new LazyKeyValue<>(
                    "setting",
                    SETTINGS_ID,
                    () -> KeyValueScoped.<SettingScope, byte[]>builder()
                            .name("settings")
                            .scope(SettingScope.class)
                            .value(byte[].class, Codecs.opaqueBytes())
                            .build());

    private BuiltinStores() {}

    /**
     * Resolve a user-routable {@code database.yml} routing/retention key to its
     * built-in category, or {@code null} if unknown. Internal sidecar stores
     * ({@link #CHECK_CATALOG}, {@link #VERBOSE_SCHEMAS}, {@link #SERVER_STARTUPS})
     * are co-located automatically with their parent categories and are not
     * independently routed via config keys.
     */
    public static @Nullable Category<?> forConfigKey(@NotNull String key) {
        return switch (key) {
            case "violation" -> VIOLATIONS;
            case "session" -> SESSIONS;
            case "player-identity" -> PLAYER_IDENTITIES;
            case "setting" -> SETTINGS;
            default -> null;
        };
    }

    /** Canonical {@link StoreId} for a built-in category, or {@code null} for non-builtin categories. */
    public static @Nullable StoreId storeIdOf(@NotNull Category<?> category) {
        if (category == VIOLATIONS) return VIOLATIONS_ID;
        if (category == SESSIONS) return SESSIONS_ID;
        if (category == SERVER_STARTUPS) return SERVER_STARTUPS_ID;
        if (category == VERBOSE_SCHEMAS) return VERBOSE_SCHEMAS_ID;
        if (category == CHECK_CATALOG) return CHECK_CATALOG_ID;
        if (category == PLAYER_IDENTITIES) return PLAYER_IDENTITIES_ID;
        if (category == SETTINGS) return SETTINGS_ID;
        return null;
    }

    /** Canonical {@link DataKind} for a built-in category, or {@code null} for non-builtin categories. */
    public static @Nullable DataKind<?, ?> kindOf(@NotNull Category<?> category) {
        if (category instanceof EventStreamCategory<?, ?> es) return es.kind();
        if (category instanceof EntityCategory<?, ?, ?> en) return en.kind();
        if (category instanceof KeyValueScopedCategory<?, ?> kv) return kv.kind();
        if (category instanceof CounterCategory<?> ct) return ct.kind();
        return null;
    }

    private static final class LazyEventStream<E, R> implements EventStreamCategory<E, R> {
        private final String id;
        private final StoreId storeId;
        private final Class<E> eventType;
        private final Supplier<E> newEvent;
        private final Class<R> recordType;
        private final Supplier<EventStream<E, R>> kindSupplier;
        private volatile EventStream<E, R> cached;

        LazyEventStream(String id, StoreId storeId, Class<E> eventType, Supplier<E> newEvent,
                        Class<R> recordType, Supplier<EventStream<E, R>> kindSupplier) {
            this.id = id;
            this.storeId = storeId;
            this.eventType = eventType;
            this.newEvent = newEvent;
            this.recordType = recordType;
            this.kindSupplier = kindSupplier;
        }

        @Override public @NotNull String id() { return id; }
        @Override public @NotNull Class<E> eventType() { return eventType; }
        @Override public @NotNull Supplier<E> newEvent() { return newEvent; }
        @Override public @NotNull Class<?> queryResultType() { return recordType; }
        @Override public @NotNull EnumSet<Capability> requiredCapabilities() { return EnumSet.of(Capability.KIND_EVENT_STREAM); }

        @Override
        public @NotNull EventStream<E, R> kind() {
            EventStream<E, R> k = cached;
            if (k == null) {
                synchronized (this) {
                    k = cached;
                    if (k == null) cached = k = kindSupplier.get();
                }
            }
            return k;
        }

        @Override public String toString() { return storeId.qualified(); }
    }

    private static final class LazyEntity<ID, E, R> implements EntityCategory<ID, E, R> {
        private final String id;
        private final StoreId storeId;
        private final Class<E> eventType;
        private final Supplier<E> newEvent;
        private final Class<R> recordType;
        private final Supplier<Entity<ID, E, R>> kindSupplier;
        private volatile Entity<ID, E, R> cached;

        LazyEntity(String id, StoreId storeId, Class<E> eventType, Supplier<E> newEvent,
                   Class<R> recordType, Supplier<Entity<ID, E, R>> kindSupplier) {
            this.id = id;
            this.storeId = storeId;
            this.eventType = eventType;
            this.newEvent = newEvent;
            this.recordType = recordType;
            this.kindSupplier = kindSupplier;
        }

        @Override public @NotNull String id() { return id; }
        @Override public @NotNull Class<E> eventType() { return eventType; }
        @Override public @NotNull Supplier<E> newEvent() { return newEvent; }
        @Override public @NotNull Class<?> queryResultType() { return recordType; }
        @Override public @NotNull EnumSet<Capability> requiredCapabilities() { return EnumSet.of(Capability.KIND_ENTITY); }

        @Override
        public @NotNull Entity<ID, E, R> kind() {
            Entity<ID, E, R> k = cached;
            if (k == null) {
                synchronized (this) {
                    k = cached;
                    if (k == null) cached = k = kindSupplier.get();
                }
            }
            return k;
        }

        @Override public String toString() { return storeId.qualified(); }
    }

    private static final class LazyKeyValue<S, V> implements KeyValueScopedCategory<S, V> {
        private final String id;
        private final StoreId storeId;
        private final Supplier<KeyValueScoped<S, V>> kindSupplier;
        private volatile KeyValueScoped<S, V> cached;

        LazyKeyValue(String id, StoreId storeId, Supplier<KeyValueScoped<S, V>> kindSupplier) {
            this.id = id;
            this.storeId = storeId;
            this.kindSupplier = kindSupplier;
        }

        @Override public @NotNull String id() { return id; }
        @SuppressWarnings({"rawtypes", "unchecked"})
        @Override public @NotNull Class<KeyValueEvent<S, V>> eventType() { return (Class) KeyValueEvent.class; }
        @SuppressWarnings("unchecked")
        @Override public @NotNull Supplier<KeyValueEvent<S, V>> newEvent() {
            return () -> (KeyValueEvent<S, V>) new SettingEvent();
        }
        @Override public @NotNull Class<?> queryResultType() { return byte[].class; }
        @Override public @NotNull EnumSet<Capability> requiredCapabilities() { return EnumSet.of(Capability.KIND_KV_SCOPED); }

        @Override
        public @NotNull KeyValueScoped<S, V> kind() {
            KeyValueScoped<S, V> k = cached;
            if (k == null) {
                synchronized (this) {
                    k = cached;
                    if (k == null) cached = k = kindSupplier.get();
                }
            }
            return k;
        }

        @Override public String toString() { return storeId.qualified(); }
    }
}
