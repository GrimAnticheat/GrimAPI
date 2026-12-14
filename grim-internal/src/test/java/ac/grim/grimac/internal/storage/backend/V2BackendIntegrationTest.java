package ac.grim.grimac.internal.storage.backend;

import ac.grim.grimac.api.storage.backend.BackendConfig;
import ac.grim.grimac.api.storage.backend.BackendContext;
import ac.grim.grimac.api.storage.backend.Backend;
import ac.grim.grimac.api.storage.backend.StorageEventHandler;
import ac.grim.grimac.api.storage.backend.KindAdapter;
import ac.grim.grimac.api.storage.category.BuiltinStores;
import ac.grim.grimac.api.storage.category.Category;
import ac.grim.grimac.api.storage.codec.Codec;
import ac.grim.grimac.api.storage.codec.EncodeShape;
import ac.grim.grimac.api.storage.event.ServerStartupEvent;
import ac.grim.grimac.api.storage.instance.OwnershipClaimResult;
import ac.grim.grimac.api.storage.instance.OwnershipRenewResult;
import ac.grim.grimac.api.storage.instance.ServerOwnershipAdapter;
import ac.grim.grimac.api.storage.instance.ServerOwnershipMetadata;
import ac.grim.grimac.api.storage.kind.Counter;
import ac.grim.grimac.api.storage.kind.CounterEvent;
import ac.grim.grimac.api.storage.kind.Entity;
import ac.grim.grimac.api.storage.kind.KeyValueScoped;
import ac.grim.grimac.api.storage.kind.ops.CounterOps;
import ac.grim.grimac.api.storage.kind.ops.EntityOps;
import ac.grim.grimac.api.storage.kind.ops.KeyValueScopedOps;
import ac.grim.grimac.api.storage.model.PlayerIdentity;
import ac.grim.grimac.api.storage.model.ServerStartupRecord;
import ac.grim.grimac.api.storage.model.SessionRecord;
import ac.grim.grimac.api.storage.event.SessionEvent;
import ac.grim.grimac.api.storage.model.SettingScope;
import ac.grim.grimac.api.storage.registry.StoreId;
import ac.grim.grimac.internal.storage.backend.mongo.MongoBackendConfig;
import ac.grim.grimac.internal.storage.backend.mongo.v2.MongoBackend;
import ac.grim.grimac.internal.storage.backend.mysql.MysqlBackendConfig;
import ac.grim.grimac.internal.storage.backend.mysql.v2.MysqlBackend;
import ac.grim.grimac.internal.storage.backend.postgres.PostgresBackendConfig;
import ac.grim.grimac.internal.storage.backend.postgres.v2.PostgresBackend;
import ac.grim.grimac.internal.storage.backend.redis.RedisBackendConfig;
import ac.grim.grimac.internal.storage.backend.redis.v2.RedisBackend;
import ac.grim.grimac.internal.storage.backend.sqlite.SqliteBackendConfig;
import ac.grim.grimac.internal.storage.backend.sqlite.v2.SqliteBackend;
import ac.grim.grimac.internal.storage.backend.sql.v2.dialect.SqliteDialect;
import ac.grim.grimac.internal.storage.category.V2BuiltinKinds;
import ac.grim.grimac.api.storage.config.TableNames;
import com.mongodb.ConnectionString;
import com.mongodb.ServerAddress;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.Socket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.logging.Logger;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Integration tests for v2 backends against real test containers.
 * Each test verifies: init → ensureStore → write via writeHandler →
 * read via GetByIdOp → verify round-trip. Gated on connectivity.
 */
@DisplayName("V2 backend integration (real containers)")
class V2BackendIntegrationTest {

    private static final Logger LOG = Logger.getLogger("V2BackendIntegrationTest");

    @Test @DisplayName("SQLite v2: entity/KV/counter write + read")
    void sqlite(@TempDir Path tempDir) throws Exception {
        SqliteBackendConfig cfg = SqliteBackendConfig.defaults("data/v2-integ.db");
        SqliteBackend backend = new SqliteBackend(cfg);
        try {
            backend.init(ctx(cfg, tempDir));
            assertTrue(Files.isDirectory(tempDir.resolve("data")),
                    "SQLite backend creates missing parent directories");
            exerciseEntity(backend, "v2_integ_players_sqlite");
            exerciseServerStartup(backend, "v2_integ_startups_sqlite");
            exerciseCounter(backend, "v2_integ_counters_sqlite");
            exerciseOwnership(backend, "v2_integ_ownership_sqlite");
            exerciseSetIfSentinel(backend, "v2_integ_set_if_sentinel_sqlite");
        } finally {
            backend.close();
        }
    }

    @Test @DisplayName("SQLite v2 legacy dialect: entity/KV/counter write + read")
    void sqliteLegacy(@TempDir Path tempDir) throws Exception {
        SqliteBackendConfig cfg = SqliteBackendConfig.defaults("data/v2-legacy-integ.db");
        SqliteBackend backend = new SqliteBackend(cfg, SqliteDialect.legacyForTest());
        try {
            backend.init(ctx(cfg, tempDir));
            assertTrue(Files.isDirectory(tempDir.resolve("data")),
                    "SQLite backend creates missing parent directories");
            exerciseEntity(backend, "v2_legacy_players_sqlite");
            exerciseServerStartup(backend, "v2_legacy_startups_sqlite");
            exerciseCounter(backend, "v2_legacy_counters_sqlite");
            exerciseOwnership(backend, "v2_legacy_ownership_sqlite");
            exerciseSetIfSentinel(backend, "v2_legacy_set_if_sentinel_sqlite");
        } finally {
            backend.close();
        }
    }

    @Test @DisplayName("Postgres v2: entity write + read")
    void postgres() throws Exception {
        String host = System.getProperty("grim.test.postgres.host", "localhost");
        int port = Integer.getInteger("grim.test.postgres.port", 5432);
        assumeReachable(host, port);
        PostgresBackendConfig cfg = new PostgresBackendConfig(
            host, port,
            System.getProperty("grim.test.postgres.database", "grim"),
            System.getProperty("grim.test.postgres.user", "postgres"),
            System.getProperty("grim.test.postgres.password", "grim-test-postgres"),
            "", 256, TableNames.DEFAULTS);
        PostgresBackend backend = new PostgresBackend(cfg);
        try {
            backend.init(ctx(cfg));
            exerciseEntity(backend, "v2_integ_players_pg");
            exerciseSetIfSentinel(backend, "v2_integ_set_if_sentinel_pg");
        } finally {
            backend.close();
        }
    }

    @Test @DisplayName("Redis v2: entity write + read")
    void redis() throws Exception {
        String host = System.getProperty("grim.test.redis.host", "localhost");
        int port = Integer.getInteger("grim.test.redis.port", 6379);
        assumeReachable(host, port);
        RedisBackendConfig cfg = new RedisBackendConfig(
            host, port, 0, null, System.getProperty("grim.test.redis.password", "grim-test-redis"),
            "v2integ:", 2000, 256, false, TableNames.DEFAULTS);
        RedisBackend backend = new RedisBackend(cfg);
        try {
            backend.init(ctx(cfg));
            exerciseEntity(backend, "v2_integ_players_redis");
            exerciseSetIfSentinel(backend, "v2_integ_set_if_sentinel_redis");
        } finally {
            backend.close();
        }
    }

    @Test @DisplayName("MySQL v2: entity write + read")
    void mysql() throws Exception {
        String host = System.getProperty("grim.test.mysql.host", "localhost");
        int port = Integer.getInteger("grim.test.mysql.port", 3306);
        assumeReachable(host, port);
        MysqlBackendConfig cfg = new MysqlBackendConfig(
            host, port,
            System.getProperty("grim.test.mysql.database", "grim"),
            System.getProperty("grim.test.mysql.user", "grim"),
            System.getProperty("grim.test.mysql.password", "grim-test-mysql"),
            "", 256, TableNames.DEFAULTS);
        MysqlBackend backend = new MysqlBackend(cfg);
        try {
            backend.init(ctx(cfg));
            exerciseEntity(backend, "v2_integ_players_mysql");
            exerciseSetIfSentinel(backend, "v2_integ_set_if_sentinel_mysql");
        } finally {
            backend.close();
        }
    }

    @Test @DisplayName("Mongo v2: entity write + read (control)")
    void mongo() throws Exception {
        String uri = System.getProperty("grim.test.mongo.uri",
                "mongodb://root:grim-test-mongo@localhost:27017/?authSource=admin");
        ServerAddress address = new ServerAddress(new ConnectionString(uri).getHosts().get(0));
        assumeReachable(address.getHost(), address.getPort());
        MongoBackendConfig cfg = new MongoBackendConfig(uri, "v2_integration_test", 64, TableNames.DEFAULTS);
        MongoBackend backend = new MongoBackend(cfg);
        try {
            backend.init(ctx(cfg));
            exerciseEntity(backend, "v2_integ_players_mongo");
            exerciseSetIfSentinel(backend, "v2_integ_set_if_sentinel_mongo");
        } finally {
            backend.close();
        }
    }

    private void exerciseSetIfSentinel(Backend backend, String storeName) throws Exception {
        String suffix = Long.toHexString(System.nanoTime());
        StoreId sessionStore = StoreId.grim(storeName + "_sessions_" + suffix);
        Entity<UUID, SessionEvent, SessionRecord> sessionsKind = V2BuiltinKinds.sessions();
        KindAdapter<Entity<UUID, SessionEvent, SessionRecord>> sessionAdapter = backend.adapterFor(sessionsKind)
                .orElseThrow(() -> new AssertionError(backend.id() + " has no Session Entity adapter"));
        sessionAdapter.ensureStore(sessionStore, sessionsKind);

        var sessionHandler = sessionAdapter.writeHandler(sessionStore, sessionsKind, BuiltinStores.SESSIONS);
        UUID player = UUID.randomUUID();
        UUID startupS = UUID.randomUUID();
        UUID startupT = UUID.randomUUID();
        UUID firstOpen = UUID.randomUUID();
        UUID secondOpen = UUID.randomUUID();
        UUID alreadyClosed = UUID.randomUUID();
        UUID otherStartup = UUID.randomUUID();
        long now = System.currentTimeMillis();
        long oldClosedAt = now + 5_000L;
        writeSession(sessionHandler, firstOpen, player, startupS, now, SessionRecord.OPEN, 0L);
        writeSession(sessionHandler, secondOpen, player, startupS, now + 1_000L, SessionRecord.OPEN, 1L);
        writeSession(sessionHandler, alreadyClosed, player, startupS, now + 2_000L, oldClosedAt, 2L);
        writeSession(sessionHandler, otherStartup, player, startupT, now + 3_000L, SessionRecord.OPEN, 3L);

        EntityOps.SetIfSentinelOp closeSessions = new EntityOps.SetIfSentinelOp(
                BuiltinStores.SESSIONS, "by_startup_open", startupS, "closed_at", SessionRecord.OPEN, null, "last_activity");
        long changed = sessionAdapter.execute(sessionStore, sessionsKind, closeSessions);
        assertEquals(2L, changed, backend.id() + ": closes every open session for one startup");

        SessionRecord first = readEntity(sessionAdapter, sessionStore, sessionsKind, BuiltinStores.SESSIONS, firstOpen);
        SessionRecord second = readEntity(sessionAdapter, sessionStore, sessionsKind, BuiltinStores.SESSIONS, secondOpen);
        SessionRecord closed = readEntity(sessionAdapter, sessionStore, sessionsKind, BuiltinStores.SESSIONS, alreadyClosed);
        SessionRecord other = readEntity(sessionAdapter, sessionStore, sessionsKind, BuiltinStores.SESSIONS, otherStartup);
        assertEquals(first.lastActivityEpochMs(), first.closedAtEpochMs(),
                backend.id() + ": first session copies its own last activity");
        assertEquals(second.lastActivityEpochMs(), second.closedAtEpochMs(),
                backend.id() + ": second session copies its own last activity");
        assertEquals(oldClosedAt, closed.closedAtEpochMs(), backend.id() + ": already-closed session keeps its close time");
        assertEquals(SessionRecord.OPEN, other.closedAtEpochMs(), backend.id() + ": other startup remains open");
        assertEquals(0L, (long) sessionAdapter.execute(sessionStore, sessionsKind, closeSessions),
                backend.id() + ": repeated session close changes no rows");

        StoreId startupStore = StoreId.grim(storeName + "_startups_" + suffix);
        Entity<UUID, ServerStartupEvent, ServerStartupRecord> startupsKind = V2BuiltinKinds.serverStartups();
        KindAdapter<Entity<UUID, ServerStartupEvent, ServerStartupRecord>> startupAdapter =
                backend.adapterFor(startupsKind)
                        .orElseThrow(() -> new AssertionError(backend.id() + " has no ServerStartup Entity adapter"));
        startupAdapter.ensureStore(startupStore, startupsKind);
        var startupHandler = startupAdapter.writeHandler(startupStore, startupsKind, BuiltinStores.SERVER_STARTUPS);
        UUID startupId = UUID.randomUUID();
        long explicitClose = now + 10_000L;
        writeStartup(startupHandler, startupId, UUID.randomUUID(), "test", now, now, ServerStartupRecord.OPEN);

        EntityOps.CountByIndexOp openStartups = new EntityOps.CountByIndexOp(
                BuiltinStores.SERVER_STARTUPS, "by_open_heartbeat", ServerStartupRecord.OPEN);
        assertEquals(1L, (long) startupAdapter.execute(startupStore, startupsKind, openStartups),
                backend.id() + ": seeded startup is indexed as open");
        EntityOps.SetIfSentinelOp closeStartup = new EntityOps.SetIfSentinelOp(
                BuiltinStores.SERVER_STARTUPS, null, startupId, "closed_at", ServerStartupRecord.OPEN, explicitClose, null);
        assertEquals(1L, (long) startupAdapter.execute(startupStore, startupsKind, closeStartup),
                backend.id() + ": closes one startup by id");
        ServerStartupRecord startup = readEntity(
                startupAdapter, startupStore, startupsKind, BuiltinStores.SERVER_STARTUPS, startupId);
        assertEquals(explicitClose, startup.closedAtEpochMs(), backend.id() + ": startup receives the explicit close time");
        assertEquals(0L, (long) startupAdapter.execute(startupStore, startupsKind, openStartups),
                backend.id() + ": closed startup leaves the open index");
        assertEquals(0L, (long) startupAdapter.execute(startupStore, startupsKind, closeStartup),
                backend.id() + ": repeated startup close changes no rows");

        // The remaining branch pair: explicit value by index, and copy-from-field by id.
        UUID startupU = UUID.randomUUID();
        UUID openByIndex = UUID.randomUUID();
        UUID openById = UUID.randomUUID();
        writeSession(sessionHandler, openByIndex, player, startupU, now + 4_000L, SessionRecord.OPEN, 4L);
        writeSession(sessionHandler, openById, player, startupT, now + 5_000L, SessionRecord.OPEN, 5L);
        assertEquals(1L, (long) sessionAdapter.execute(sessionStore, sessionsKind, new EntityOps.SetIfSentinelOp(
                BuiltinStores.SESSIONS, "by_startup_open", startupU, "closed_at", SessionRecord.OPEN, explicitClose, null)));
        assertEquals(explicitClose, readEntity(sessionAdapter, sessionStore, sessionsKind, BuiltinStores.SESSIONS, openByIndex).closedAtEpochMs(),
                backend.id() + ": explicit value applies by index");
        assertEquals(1L, (long) sessionAdapter.execute(sessionStore, sessionsKind, new EntityOps.SetIfSentinelOp(
                BuiltinStores.SESSIONS, null, openById, "closed_at", SessionRecord.OPEN, null, "last_activity")));
        SessionRecord byId = readEntity(sessionAdapter, sessionStore, sessionsKind, BuiltinStores.SESSIONS, openById);
        assertEquals(byId.lastActivityEpochMs(), byId.closedAtEpochMs(), backend.id() + ": copy from field applies by id");
    }

    private static <ID, E, R> R readEntity(KindAdapter<Entity<ID, E, R>> adapter, StoreId store,
            Entity<ID, E, R> kind, Category<?> category, ID id) throws Exception {
        Optional<R> record = adapter.execute(store, kind, new EntityOps.GetByIdOp<>(category, id));
        return record.orElseThrow(() -> new AssertionError("missing seeded entity " + id));
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private void exerciseEntity(Backend backend, String storeName) throws Exception {
        Entity playersKind = V2BuiltinKinds.players();
        KindAdapter adapter = backend.adapterFor(playersKind).orElseThrow(
            () -> new AssertionError(backend.id() + " has no Entity adapter"));
        StoreId id = StoreId.grim(storeName);

        // The store name is fixed, so start empty: rows left by earlier runs against the same
        // database would push this run's row out of the by-name page below.
        adapter.dropStore(id, playersKind);
        adapter.ensureStore(id, playersKind);

        var handler = adapter.writeHandler(id, playersKind, BuiltinStores.PLAYER_IDENTITIES);
        var event = new ac.grim.grimac.api.storage.event.PlayerIdentityEvent();
        UUID testUuid = UUID.randomUUID();
        event.uuid(testUuid);
        event.currentName("V2IntegTest");
        event.firstSeenEpochMs(System.currentTimeMillis());
        event.lastSeenEpochMs(System.currentTimeMillis());
        handler.onEvent(event, 0, true);

        String updatedName = "V2IntegTestZ";
        long nowForIdentity = System.currentTimeMillis();
        adapter.execute(id, playersKind, new EntityOps.UpsertOp<>(
                BuiltinStores.PLAYER_IDENTITIES,
                new PlayerIdentity(testUuid, updatedName, nowForIdentity - 1000L, nowForIdentity + 1000L)));

        EntityOps.GetByIdOp getOp = new EntityOps.GetByIdOp(BuiltinStores.PLAYER_IDENTITIES, testUuid);
        Optional<PlayerIdentity> result = (Optional<PlayerIdentity>) adapter.execute(id, playersKind, getOp);

        assertTrue(result.isPresent(), backend.id() + ": should read back written player");
        assertEquals(updatedName, result.get().currentName(), backend.id() + ": name match after UpsertOp");
        assertEquals(testUuid, result.get().uuid(), backend.id() + ": uuid match");

        EntityOps.FindByIndexOp<PlayerIdentity> byNameOp = new EntityOps.FindByIndexOp<>(
            BuiltinStores.PLAYER_IDENTITIES, "by_name", updatedName.toLowerCase(java.util.Locale.ROOT), null, 10);
        var byName = (ac.grim.grimac.api.storage.query.Page<PlayerIdentity>)
            adapter.execute(id, playersKind, byNameOp);
        assertTrue(byName.items().stream().anyMatch(p -> p.uuid().equals(testUuid)),
            backend.id() + ": case-insensitive player exact lookup");

        EntityOps.PrefixIndexOp<PlayerIdentity> byPrefixOp = new EntityOps.PrefixIndexOp<>(
            BuiltinStores.PLAYER_IDENTITIES, "by_name", updatedName.substring(0, 7).toUpperCase(java.util.Locale.ROOT), null, 10);
        var byPrefix = (ac.grim.grimac.api.storage.query.Page<PlayerIdentity>)
            adapter.execute(id, playersKind, byPrefixOp);
        assertTrue(byPrefix.items().stream().anyMatch(p -> p.uuid().equals(testUuid)),
            backend.id() + ": case-insensitive player prefix lookup");

        exerciseScopedKv(backend, "v2_integ_settings_" + Long.toHexString(System.nanoTime()));
        LOG.info(() -> backend.id() + ": write + read OK for " + testUuid);
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private void exerciseServerStartup(Backend backend, String storeName) throws Exception {
        Entity startupsKind = V2BuiltinKinds.serverStartups();
        KindAdapter adapter = backend.adapterFor(startupsKind).orElseThrow(
            () -> new AssertionError(backend.id() + " has no ServerStartup Entity adapter"));
        StoreId id = StoreId.grim(storeName + "_" + Long.toHexString(System.nanoTime()));

        adapter.ensureStore(id, startupsKind);

        var handler = adapter.writeHandler(id, startupsKind, BuiltinStores.SERVER_STARTUPS);
        UUID startupId = UUID.randomUUID();
        UUID instanceId = UUID.randomUUID();
        long now = System.currentTimeMillis();
        byte[] emptyManifest = new byte[] {1, 1, 0, 0};
        byte[] grownManifest = new byte[] {1, 1, 0, 1, 42, 7};
        writeStartup(handler, startupId, instanceId, "test", now - 1000L, now, ServerStartupRecord.OPEN,
                emptyManifest);
        writeStartup(handler, startupId, instanceId, "test", now - 1000L, now + 1L, ServerStartupRecord.OPEN,
                grownManifest);

        EntityOps.GetByIdOp getOp = new EntityOps.GetByIdOp(BuiltinStores.SERVER_STARTUPS, startupId);
        Optional<ServerStartupRecord> result = (Optional<ServerStartupRecord>) adapter.execute(id, startupsKind, getOp);

        assertTrue(result.isPresent(), backend.id() + ": should read back written startup");
        assertEquals(startupId, result.get().startupId(), backend.id() + ": startup id match");
        assertEquals(instanceId, result.get().instanceId(), backend.id() + ": instance id match");
        assertEquals(now + 1L, result.get().lastHeartbeatEpochMs(), backend.id() + ": heartbeat match");
        assertArrayEquals(grownManifest, result.get().verboseManifest(),
                backend.id() + ": startup verbose manifest grows after template registration");
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private void exerciseScopedKv(Backend backend, String storeName) throws Exception {
        StoreId settingsStore = StoreId.grim(storeName);
        KeyValueScoped settingsKind = V2BuiltinKinds.settings();
        KindAdapter adapter = backend.adapterFor(settingsKind).orElseThrow(
            () -> new AssertionError(backend.id() + " has no scoped KV adapter"));

        adapter.ensureStore(settingsStore, settingsKind);

        String scopeKey = "grim-core";
        byte[] first = "one".getBytes(java.nio.charset.StandardCharsets.UTF_8);
        byte[] second = "two".getBytes(java.nio.charset.StandardCharsets.UTF_8);
        adapter.execute(settingsStore, settingsKind,
            new KeyValueScopedOps.PutOp(BuiltinStores.SETTINGS, SettingScope.SERVER, scopeKey, "key", first));
        adapter.execute(settingsStore, settingsKind,
            new KeyValueScopedOps.PutAllOp(BuiltinStores.SETTINGS, SettingScope.SERVER, scopeKey,
                Map.of("key", second, "other", first)));

        Optional<byte[]> got = (Optional<byte[]>) adapter.execute(settingsStore, settingsKind,
            new KeyValueScopedOps.GetOp(BuiltinStores.SETTINGS, SettingScope.SERVER, scopeKey, "key"));
        assertTrue(got.isPresent(), backend.id() + ": KV get should find key");
        assertArrayEquals(second, got.get(), backend.id() + ": KV latest value wins");

        Map<String, Object> all = (Map<String, Object>) adapter.execute(settingsStore, settingsKind,
            new KeyValueScopedOps.GetAllOp(BuiltinStores.SETTINGS, SettingScope.SERVER, scopeKey));
        assertEquals(2, all.size(), backend.id() + ": KV getAll row count");
        assertArrayEquals(first, (byte[]) all.get("other"), backend.id() + ": KV getAll preserves bytes");

        long count = (Long) adapter.execute(settingsStore, settingsKind,
            new KeyValueScopedOps.CountOp(BuiltinStores.SETTINGS, SettingScope.SERVER, scopeKey));
        assertEquals(2L, count, backend.id() + ": KV count");

        adapter.execute(settingsStore, settingsKind,
            new KeyValueScopedOps.RemoveOp(BuiltinStores.SETTINGS, SettingScope.SERVER, scopeKey, "key"));
        Optional<byte[]> removed = (Optional<byte[]>) adapter.execute(settingsStore, settingsKind,
            new KeyValueScopedOps.GetOp(BuiltinStores.SETTINGS, SettingScope.SERVER, scopeKey, "key"));
        assertTrue(removed.isEmpty(), backend.id() + ": KV remove deletes key");
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private void exerciseCounter(Backend backend, String storeName) throws Exception {
        StoreId counterStore = StoreId.grim(storeName + "_" + Long.toHexString(System.nanoTime()));
        Counter<String> counterKind = Counter.<String>builder()
            .name("test-counter")
            .key(String.class, STRING_CODEC)
            .build();
        KindAdapter adapter = backend.adapterFor(counterKind).orElseThrow(
            () -> new AssertionError(backend.id() + " has no Counter adapter"));

        adapter.ensureStore(counterStore, counterKind);

        var handler = adapter.writeHandler(counterStore, counterKind,
            (ac.grim.grimac.api.storage.category.Category) BuiltinStores.SETTINGS);
        CounterEvent<String> event = new CounterEvent<>();
        event.key = "flags";
        event.delta = 2L;
        handler.onEvent(event, 0, true);

        long afterIncrement = (Long) adapter.execute(counterStore, counterKind,
            new CounterOps.IncrementByOp<>(BuiltinStores.SETTINGS, "flags", 3L));
        assertEquals(5L, afterIncrement, backend.id() + ": counter increment merges");

        long afterLowerSet = (Long) adapter.execute(counterStore, counterKind,
            new CounterOps.SetIfHigherOp<>(BuiltinStores.SETTINGS, "flags", 4L));
        assertEquals(5L, afterLowerSet, backend.id() + ": counter setIfHigher preserves higher value");

        long afterHigherSet = (Long) adapter.execute(counterStore, counterKind,
            new CounterOps.SetIfHigherOp<>(BuiltinStores.SETTINGS, "flags", 9L));
        assertEquals(9L, afterHigherSet, backend.id() + ": counter setIfHigher raises value");
    }

    private void exerciseOwnership(Backend backend, String storeName) throws Exception {
        StoreId ownershipStore = StoreId.grim(storeName + "_" + Long.toHexString(System.nanoTime()));
        ServerOwnershipAdapter ownership = backend.ownershipAdapter().orElseThrow(
                () -> new AssertionError(backend.id() + " has no ownership adapter"));
        ownership.ensureStore(ownershipStore);

        UUID persistentId = UUID.randomUUID();
        UUID firstStartup = UUID.randomUUID();
        UUID firstFence = UUID.randomUUID();
        UUID secondStartup = UUID.randomUUID();
        UUID secondFence = UUID.randomUUID();
        ServerOwnershipMetadata metadata = new ServerOwnershipMetadata(
                "server-a", "localhost", "test", "1.21.11");

        OwnershipClaimResult firstClaim = ownership.claimOwnership(
                ownershipStore, persistentId, firstStartup, firstFence, 250L, metadata);
        assertTrue(firstClaim.claimed(), backend.id() + ": first ownership claim succeeds");
        assertTrue(ownership.readOwnership(ownershipStore, persistentId).isPresent(),
                backend.id() + ": claimed ownership row is readable");

        OwnershipClaimResult duplicateClaim = ownership.claimOwnership(
                ownershipStore, persistentId, secondStartup, secondFence, 250L, metadata);
        assertFalse(duplicateClaim.claimed(), backend.id() + ": active duplicate claim is denied");
        assertEquals(firstStartup, duplicateClaim.currentOwner().ownerStartupId(),
                backend.id() + ": duplicate denial reports current owner");

        OwnershipRenewResult renewed = ownership.renewOwnership(
                ownershipStore, persistentId, firstStartup, firstFence, 250L);
        assertTrue(renewed.renewed(), backend.id() + ": current owner renews");

        Thread.sleep(300L);

        OwnershipClaimResult takeover = ownership.claimOwnership(
                ownershipStore, persistentId, secondStartup, secondFence, 1_000L, metadata);
        assertTrue(takeover.claimed(), backend.id() + ": expired ownership can be claimed");
        assertEquals(firstStartup, takeover.previousOwner().ownerStartupId(),
                backend.id() + ": takeover reports expired owner for recovery");

        OwnershipRenewResult staleRenew = ownership.renewOwnership(
                ownershipStore, persistentId, firstStartup, firstFence, 1_000L);
        assertFalse(staleRenew.renewed(), backend.id() + ": old fence cannot renew after takeover");

        assertFalse(ownership.closeOwnership(ownershipStore, persistentId, firstStartup, firstFence, "stale"),
                backend.id() + ": old fence cannot close new owner");
        assertTrue(ownership.closeOwnership(ownershipStore, persistentId, secondStartup, secondFence, "shutdown"),
                backend.id() + ": current owner closes cleanly");

        OwnershipClaimResult afterClose = ownership.claimOwnership(
                ownershipStore, persistentId, UUID.randomUUID(), UUID.randomUUID(), 1_000L, metadata);
        assertTrue(afterClose.claimed(), backend.id() + ": closed ownership can be claimed immediately");
    }

    private static void writeSession(StorageEventHandler<SessionEvent> handler, UUID sessionId, UUID playerId,
                                     UUID startupId, long started, long closedAtEpochMs, long sequence) throws Exception {
        SessionEvent se = new SessionEvent();
        se.sessionId(sessionId)
            .playerUuid(playerId)
            .startupId(startupId)
            .startedEpochMs(started)
            .lastActivityEpochMs(started + 100L)
            .closedAtEpochMs(closedAtEpochMs)
            .grimVersion("test")
            .clientBrand("vanilla")
            .clientVersion(772)
            .serverVersionString("1.21.11");
        handler.onEvent(se, sequence, true);
    }

    private static void writeStartup(ac.grim.grimac.api.storage.backend.StorageEventHandler<ServerStartupEvent> handler,
                                     UUID startupId, UUID instanceId, String serverName, long started,
                                     long lastHeartbeat, long closedAt) throws Exception {
        writeStartup(handler, startupId, instanceId, serverName, started, lastHeartbeat, closedAt, null);
    }

    private static void writeStartup(ac.grim.grimac.api.storage.backend.StorageEventHandler<ServerStartupEvent> handler,
                                     UUID startupId, UUID instanceId, String serverName, long started,
                                     long lastHeartbeat, long closedAt, byte[] verboseManifest) throws Exception {
        ServerStartupEvent se = new ServerStartupEvent();
        se.startupId(startupId)
            .instanceId(instanceId)
            .serverName(serverName)
            .startedEpochMs(started)
            .lastHeartbeatEpochMs(lastHeartbeat)
            .closedAtEpochMs(closedAt)
            .grimVersion("test")
            .serverVersionString("1.8.8")
            .hostname("localhost")
            .closeReason(closedAt == ServerStartupRecord.OPEN ? null : "graceful")
            .verboseManifest(verboseManifest);
        handler.onEvent(se, 0L, true);
    }

    private static BackendContext ctx(BackendConfig cfg) {
        return ctx(cfg, Path.of("/tmp"));
    }

    private static BackendContext ctx(BackendConfig cfg, Path dataDirectory) {
        return new BackendContext() {
            @Override public Logger logger() { return LOG; }
            @Override public Path dataDirectory() { return dataDirectory; }
            @Override public BackendConfig config() { return cfg; }
        };
    }

    private static final Codec<String> STRING_CODEC = new Codec<>() {
        @Override public Class<String> recordType() { return String.class; }
        @Override public EncodeShape shape() { throw new UnsupportedOperationException("counter key only"); }
        @Override public int version() { return 1; }
        @Override public Object indexField(String record, String fieldName) { return null; }
    };

    private static void assumeReachable(String host, int port) {
        try (Socket s = new Socket(host, port)) {
            Assumptions.assumeTrue(s.isConnected());
        } catch (Exception e) {
            Assumptions.assumeTrue(false, host + ":" + port + " unreachable");
        }
    }
}
