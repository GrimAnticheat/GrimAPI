package ac.grim.grimac.internal.storage.copy;

import ac.grim.grimac.api.storage.backend.Backend;
import ac.grim.grimac.api.storage.backend.BackendConfig;
import ac.grim.grimac.api.storage.backend.BackendException;
import ac.grim.grimac.api.storage.backend.BackendContext;
import ac.grim.grimac.api.storage.backend.KindAdapter;
import ac.grim.grimac.api.storage.backend.StorageEventHandler;
import ac.grim.grimac.api.storage.category.BuiltinStores;
import ac.grim.grimac.api.storage.check.CheckCatalogRepairResult;
import ac.grim.grimac.api.storage.config.TableNames;
import ac.grim.grimac.api.storage.event.PlayerIdentityEvent;
import ac.grim.grimac.api.storage.event.ViolationEvent;
import ac.grim.grimac.api.storage.instance.ServerOwnershipGate;
import ac.grim.grimac.api.storage.kind.Entity;
import ac.grim.grimac.api.storage.kind.EventStream;
import ac.grim.grimac.api.storage.model.CheckCatalogRecord;
import ac.grim.grimac.api.storage.model.PlayerIdentity;
import ac.grim.grimac.api.storage.model.ServerStartupRecord;
import ac.grim.grimac.api.storage.model.SessionRecord;
import ac.grim.grimac.api.storage.model.VerboseFormat;
import ac.grim.grimac.api.storage.model.VerboseSchemaRecord;
import ac.grim.grimac.api.storage.model.ViolationRecord;
import ac.grim.grimac.api.storage.query.Page;
import ac.grim.grimac.internal.storage.backend.SqlTestDatabases;
import ac.grim.grimac.internal.storage.backend.redis.v2.RedisBackend;
import ac.grim.grimac.internal.storage.backend.sqlite.SqliteBackendConfig;
import ac.grim.grimac.internal.storage.backend.sqlite.v2.SqliteBackend;
import ac.grim.grimac.internal.storage.checks.CheckCatalogRepairRunner;
import ac.grim.grimac.internal.storage.checks.JdbcCheckCatalogRepair;
import ac.grim.grimac.internal.storage.util.UuidV7;
import com.mongodb.client.MongoDatabase;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.sqlite.Function;
import org.sqlite.SQLiteConnection;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;

import java.sql.Connection;
import java.sql.Statement;
import java.sql.ResultSet;
import javax.sql.DataSource;
import java.nio.file.Path;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Logger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class BackendToBackendCopierTest {

    @SuppressWarnings({"unchecked", "rawtypes"})
    @Test
    void copiesAllCoreStoresAndRepairsCheckIds(@TempDir Path dir) throws Exception {
        Backend src = openSqlite(dir, "src.db");
        Backend dst = openSqlite(dir, "dst.db");
        try {
            KindAdapter<Entity<?, ?, ?>> srcEntity = (KindAdapter) src.adapterFor(BuiltinStores.SESSIONS.kind()).orElseThrow();
            KindAdapter<EventStream<?, ?>> srcStream = (KindAdapter) src.adapterFor(BuiltinStores.VIOLATIONS.kind()).orElseThrow();
            srcEntity.ensureStore(BuiltinStores.CHECK_CATALOG_ID, BuiltinStores.CHECK_CATALOG.kind());
            srcEntity.ensureStore(BuiltinStores.PLAYER_IDENTITIES_ID, BuiltinStores.PLAYER_IDENTITIES.kind());
            srcEntity.ensureStore(BuiltinStores.SESSIONS_ID, BuiltinStores.SESSIONS.kind());
            srcStream.ensureStore(BuiltinStores.VIOLATIONS_ID, BuiltinStores.VIOLATIONS.kind());

            UUID player = UUID.randomUUID();
            UUID session = UUID.randomUUID();
            String stableKey = "grim.badpackets.a";
            int legacyHash = stableKey.hashCode();

            srcEntity.execute(BuiltinStores.CHECK_CATALOG_ID, BuiltinStores.CHECK_CATALOG.kind(),
                    BuiltinStores.CHECK_CATALOG.upsert(new CheckCatalogRecord(
                            stableKey, 7, "BadPacketsA", "desc", JdbcCheckCatalogRepair.STUB_VERSION, 100L)));
            srcEntity.execute(BuiltinStores.PLAYER_IDENTITIES_ID, BuiltinStores.PLAYER_IDENTITIES.kind(),
                    BuiltinStores.PLAYER_IDENTITIES.upsert(new PlayerIdentity(player, "Alice", 10L, 20L)));
            srcEntity.execute(BuiltinStores.SESSIONS_ID, BuiltinStores.SESSIONS.kind(),
                    BuiltinStores.SESSIONS.upsert(new SessionRecord(
                            session, player, "srv", 10L, 20L, 20L, "3.0", "vanilla", 767, "1.21", null)));
            StorageEventHandler<ViolationEvent> vw = srcStream.writeHandler(
                    BuiltinStores.VIOLATIONS_ID, BuiltinStores.VIOLATIONS.kind(), BuiltinStores.VIOLATIONS);
            vw.onEvent(new ViolationEvent().id(UuidV7.next()).sessionId(session).playerUuid(player)
                    .checkId(legacyHash).vl(3.0).occurredEpochMs(15L).verbose("flag").verboseFormat(VerboseFormat.TEXT), 0, true);

            BackendToBackendCopier copier = new BackendToBackendCopier(src, dst);
            BackendToBackendCopier.Result copied = copier.run(n -> {});
            assertEquals(1L, copied.players());
            assertEquals(1L, copied.sessions());
            assertEquals(1L, copied.violations());

            BackendException repeat = assertThrows(BackendException.class, () -> copier.run(n -> {}));
            assertTrue(repeat.getMessage().contains("already contains violations"));

            // Revoke after executing the UPDATE. Losing ownership must roll the transaction back.
            AtomicInteger checks = new AtomicInteger();
            assertThrows(IllegalStateException.class, () -> CheckCatalogRepairRunner.run(
                    dst, Map.of(legacyHash, 7), "3.0.200", () -> {
                        if (checks.incrementAndGet() == 3) throw new IllegalStateException("lease lost");
                    }));
            CheckCatalogRepairResult repair = CheckCatalogRepairRunner.run(dst, Map.of(legacyHash, 7), "3.0.200");
            assertEquals(1, repair.mappingsApplied());
            assertEquals(1L, repair.violationsUpdated());
            assertEquals(1L, repair.catalogVersionsUpdated());

            KindAdapter<EventStream<?, ?>> dstStream = (KindAdapter) dst.adapterFor(BuiltinStores.VIOLATIONS.kind()).orElseThrow();
            Page<ViolationRecord> vPage = dstStream.execute(BuiltinStores.VIOLATIONS_ID, BuiltinStores.VIOLATIONS.kind(),
                    BuiltinStores.VIOLATIONS.page("session_id", session, null, 10));
            assertEquals(1, vPage.items().size());
            assertEquals(7, vPage.items().get(0).checkId());
            assertEquals("flag", vPage.items().get(0).verbose());

            copier.dropSource();
            assertTrue(srcEntity.execute(BuiltinStores.PLAYER_IDENTITIES_ID, BuiltinStores.PLAYER_IDENTITIES.kind(),
                    BuiltinStores.PLAYER_IDENTITIES.getById(player)).isEmpty());
        } finally {
            src.close();
            dst.close();
        }
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    @Test
    void copiesStartupsSchemasIdentitylessSessionsAndOrphanViolations(@TempDir Path dir) throws Exception {
        Backend src = openSqlite(dir, "src-full.db");
        Backend dst = openSqlite(dir, "dst-full.db");
        try {
            KindAdapter<Entity<?, ?, ?>> srcEntity = (KindAdapter) src.adapterFor(BuiltinStores.SESSIONS.kind()).orElseThrow();
            KindAdapter<EventStream<?, ?>> srcStream = (KindAdapter) src.adapterFor(BuiltinStores.VIOLATIONS.kind()).orElseThrow();
            srcEntity.ensureStore(BuiltinStores.SERVER_STARTUPS_ID, BuiltinStores.SERVER_STARTUPS.kind());
            srcEntity.ensureStore(BuiltinStores.VERBOSE_SCHEMAS_ID, BuiltinStores.VERBOSE_SCHEMAS.kind());
            srcEntity.ensureStore(BuiltinStores.PLAYER_IDENTITIES_ID, BuiltinStores.PLAYER_IDENTITIES.kind());
            srcEntity.ensureStore(BuiltinStores.SESSIONS_ID, BuiltinStores.SESSIONS.kind());
            srcStream.ensureStore(BuiltinStores.VIOLATIONS_ID, BuiltinStores.VIOLATIONS.kind());

            UUID startupId = UUID.randomUUID();
            UUID instanceId = UUID.randomUUID();
            UUID player1 = UUID.randomUUID();
            UUID player2 = UUID.randomUUID();
            UUID session1 = UUID.randomUUID();
            UUID session2 = UUID.randomUUID();
            UUID orphanSession = UUID.randomUUID();
            String schemaKey = VerboseSchemaRecord.keyOf(1, 7, 1);

            srcEntity.execute(BuiltinStores.SERVER_STARTUPS_ID, BuiltinStores.SERVER_STARTUPS.kind(),
                    BuiltinStores.SERVER_STARTUPS.upsert(new ServerStartupRecord(
                            startupId, instanceId, "lobby-1", "3.1", "1.21.11", "host-a", 10L, 20L, 30L, "shutdown", null)));
            srcEntity.execute(BuiltinStores.VERBOSE_SCHEMAS_ID, BuiltinStores.VERBOSE_SCHEMAS.kind(),
                    BuiltinStores.VERBOSE_SCHEMAS.upsert(new VerboseSchemaRecord(
                            schemaKey, 1, 7, 1, new byte[]{1, 2, 3}, 10L)));
            // Only player1 has an identity row; player2 has a session without an identity row.
            srcEntity.execute(BuiltinStores.PLAYER_IDENTITIES_ID, BuiltinStores.PLAYER_IDENTITIES.kind(),
                    BuiltinStores.PLAYER_IDENTITIES.upsert(new PlayerIdentity(player1, "Alice", 10L, 20L)));
            srcEntity.execute(BuiltinStores.SESSIONS_ID, BuiltinStores.SESSIONS.kind(),
                    BuiltinStores.SESSIONS.upsert(new SessionRecord(
                            session1, player1, null, 10L, 20L, 30L, null, "vanilla", 767, null, null, startupId)));
            srcEntity.execute(BuiltinStores.SESSIONS_ID, BuiltinStores.SESSIONS.kind(),
                    BuiltinStores.SESSIONS.upsert(new SessionRecord(
                            session2, player2, null, 11L, 21L, 31L, null, "vanilla", 767, null, null, startupId)));

            // Two violations at identical timestamp with distinct UUIDv7 IDs: one on session1, one orphan.
            StorageEventHandler<ViolationEvent> vw = srcStream.writeHandler(
                    BuiltinStores.VIOLATIONS_ID, BuiltinStores.VIOLATIONS.kind(), BuiltinStores.VIOLATIONS);
            vw.onEvent(new ViolationEvent().id(UuidV7.next()).sessionId(session1).playerUuid(player1)
                    .checkId(7).vl(1.0).occurredEpochMs(15L).verbose("normal").verboseFormat(VerboseFormat.TEXT), 0, false);
            vw.onEvent(new ViolationEvent().id(UuidV7.next()).sessionId(orphanSession).playerUuid(player1)
                    .checkId(7).vl(2.0).occurredEpochMs(15L).verbose("no-session").verboseFormat(VerboseFormat.TEXT), 1, true);

            BackendToBackendCopier copier = new BackendToBackendCopier(src, dst);
            BackendToBackendCopier.Result copied = copier.run(n -> {});
            assertEquals(1L, copied.players());
            assertEquals(2L, copied.sessions());
            assertEquals(2L, copied.violations());

            KindAdapter<Entity<?, ?, ?>> dstEntity = (KindAdapter) dst.adapterFor(BuiltinStores.SESSIONS.kind()).orElseThrow();
            KindAdapter<EventStream<?, ?>> dstStream = (KindAdapter) dst.adapterFor(BuiltinStores.VIOLATIONS.kind()).orElseThrow();
            assertTrue(dstEntity.execute(BuiltinStores.SERVER_STARTUPS_ID, BuiltinStores.SERVER_STARTUPS.kind(),
                    BuiltinStores.SERVER_STARTUPS.getById(startupId)).isPresent());
            assertTrue(dstEntity.execute(BuiltinStores.VERBOSE_SCHEMAS_ID, BuiltinStores.VERBOSE_SCHEMAS.kind(),
                    BuiltinStores.VERBOSE_SCHEMAS.getById(schemaKey)).isPresent());
            assertTrue(dstEntity.execute(BuiltinStores.SESSIONS_ID, BuiltinStores.SESSIONS.kind(),
                    BuiltinStores.SESSIONS.getById(session1)).isPresent());
            assertTrue(dstEntity.execute(BuiltinStores.SESSIONS_ID, BuiltinStores.SESSIONS.kind(),
                    BuiltinStores.SESSIONS.getById(session2)).isPresent());
            Page<ViolationRecord> dstViolations = dstStream.execute(BuiltinStores.VIOLATIONS_ID, BuiltinStores.VIOLATIONS.kind(),
                    BuiltinStores.VIOLATIONS.rangeByTime(0L, Long.MAX_VALUE, null, 25));
            assertEquals(2, dstViolations.items().size());

            copier.dropSource();
            assertTrue(srcEntity.execute(BuiltinStores.SERVER_STARTUPS_ID, BuiltinStores.SERVER_STARTUPS.kind(),
                    BuiltinStores.SERVER_STARTUPS.getById(startupId)).isEmpty());
            assertTrue(srcEntity.execute(BuiltinStores.VERBOSE_SCHEMAS_ID, BuiltinStores.VERBOSE_SCHEMAS.kind(),
                    BuiltinStores.VERBOSE_SCHEMAS.getById(schemaKey)).isEmpty());
            assertTrue(srcEntity.execute(BuiltinStores.SESSIONS_ID, BuiltinStores.SESSIONS.kind(),
                    BuiltinStores.SESSIONS.getById(session2)).isEmpty());
            assertEquals(0, srcStream.execute(BuiltinStores.VIOLATIONS_ID, BuiltinStores.VIOLATIONS.kind(),
                    BuiltinStores.VIOLATIONS.rangeByTime(0L, Long.MAX_VALUE, null, 25)).items().size());
        } finally {
            src.close();
            dst.close();
        }
    }

    @Test
    void copiesHistoryThroughMongoTimeSeriesWithAnUnboundedStart(@TempDir Path dir) throws Exception {
        Backend mongo = SqlTestDatabases.mongo(new SqlTestDatabases.Logs(), SqlTestDatabases.uniqueTable("grim_copy"));
        try (SqlTestDatabases.Target src = SqlTestDatabases.sqlite(dir, "source.db");
             SqlTestDatabases.Target dst = SqlTestDatabases.sqlite(dir, "restored.db")) {
            EventStream<ViolationEvent, ViolationRecord> kind = BuiltinStores.VIOLATIONS.kind();
            KindAdapter<EventStream<ViolationEvent, ViolationRecord>> events = src.backend().adapterFor(kind).orElseThrow();
            events.ensureStore(BuiltinStores.VIOLATIONS_ID, kind);
            StorageEventHandler<ViolationEvent> writer = events.writeHandler(
                    BuiltinStores.VIOLATIONS_ID, kind, BuiltinStores.VIOLATIONS);
            UUID player = UUID.randomUUID();
            UUID session = UUID.randomUUID();
            KindAdapter<Entity<UUID, PlayerIdentityEvent, PlayerIdentity>> players =
                    src.backend().adapterFor(BuiltinStores.PLAYER_IDENTITIES.kind()).orElseThrow();
            players.ensureStore(BuiltinStores.PLAYER_IDENTITIES_ID, BuiltinStores.PLAYER_IDENTITIES.kind());
            // Cross a page boundary with equal timestamps and no session row.
            for (int i = 0; i < 51; i++) {
                players.execute(BuiltinStores.PLAYER_IDENTITIES_ID, BuiltinStores.PLAYER_IDENTITIES.kind(),
                        BuiltinStores.PLAYER_IDENTITIES.upsert(new PlayerIdentity(UUID.randomUUID(), "Player" + i, 1, 2)));
                writer.onEvent(new ViolationEvent().id(UuidV7.next()).sessionId(session).playerUuid(player)
                        .checkId(7).occurredEpochMs(15L).verbose("row-" + i), i, i == 50);
            }
            assertEquals(51, new BackendToBackendCopier(src.backend(), mongo, 50).run(n -> {}).violations());
            BackendException repeat = assertThrows(BackendException.class,
                    () -> new BackendToBackendCopier(src.backend(), mongo).run(n -> {}));
            assertTrue(repeat.getMessage().contains("already contains violations"));
            assertEquals(51, CheckCatalogRepairRunner.run(mongo, Map.of(7, 8), null).violationsUpdated());
            BackendToBackendCopier.Result restored = new BackendToBackendCopier(mongo, dst.backend(), 50).run(n -> {});
            assertEquals(51, restored.violations());
            assertEquals(51, restored.players());
            assertEquals(51L, dst.backend().adapterFor(kind).orElseThrow().execute(
                    BuiltinStores.VIOLATIONS_ID, kind, BuiltinStores.VIOLATIONS.count("check_id", 8)));
            assertTrue(mongo.adapterFor(kind).orElseThrow().execute(BuiltinStores.VIOLATIONS_ID, kind,
                    BuiltinStores.VIOLATIONS.rangeByTime(Long.MIN_VALUE, 15L, null, 50)).items().isEmpty());
        } finally {
            try {
                mongo.unwrap(MongoDatabase.class).orElseThrow().drop();
            } finally {
                mongo.close();
            }
        }
    }

    @Test
    void refusesConflictingInsertOnlyIdsBeforeTouchingDestination(@TempDir Path dir) throws Exception {
        try (SqlTestDatabases.Target src = SqlTestDatabases.sqlite(dir, "source.db");
             SqlTestDatabases.Target dst = SqlTestDatabases.sqlite(dir, "target.db");
             Connection connection = dst.open(); Statement stmt = connection.createStatement()) {
            insertCheck(src.backend(), "movement", 1, "New name");
            insertCheck(dst.backend(), "combat", 1, "Combat");
            insertCheck(dst.backend(), "movement", 2, "Old name");
            BackendToBackendCopier copier = new BackendToBackendCopier(src.backend(), dst.backend());
            BackendException error = assertThrows(BackendException.class, () -> copier.run(n -> {}));
            assertTrue(error.getMessage().contains("Incompatible check catalog"));
            try (ResultSet rs = stmt.executeQuery("SELECT display FROM grim_checks WHERE stable_key='movement'")) {
                assertTrue(rs.next());
                assertEquals("Old name", rs.getString(1));
            }
            try (ResultSet rs = stmt.executeQuery("SELECT count(*) FROM sqlite_master WHERE name='grim_violations'")) {
                assertTrue(rs.next());
                assertEquals(0, rs.getInt(1));
            }
        }
    }

    private static void insertCheck(Backend backend, String key, int id, String display) throws Exception {
        backend.adapterFor(BuiltinStores.CHECK_CATALOG.kind()).orElseThrow()
                .ensureStore(BuiltinStores.CHECK_CATALOG_ID, BuiltinStores.CHECK_CATALOG.kind());
        backend.adapterFor(BuiltinStores.CHECK_CATALOG.kind()).orElseThrow().execute(
                BuiltinStores.CHECK_CATALOG_ID, BuiltinStores.CHECK_CATALOG.kind(),
                BuiltinStores.CHECK_CATALOG.upsert(new CheckCatalogRecord(key, id, display, null, "3", 1)));
    }

    private static void insertViolation(Backend backend) throws Exception {
        EventStream<ViolationEvent, ViolationRecord> kind = BuiltinStores.VIOLATIONS.kind();
        KindAdapter<EventStream<ViolationEvent, ViolationRecord>> events = backend.adapterFor(kind).orElseThrow();
        events.ensureStore(BuiltinStores.VIOLATIONS_ID, kind);
        events.writeHandler(BuiltinStores.VIOLATIONS_ID, kind, BuiltinStores.VIOLATIONS)
                .onEvent(new ViolationEvent().id(UuidV7.next()).sessionId(UUID.randomUUID())
                        .playerUuid(UUID.randomUUID()).checkId(7).occurredEpochMs(15L), 0, true);
    }

    @Test
    void malformedLegacyPlayerIdCannotReportSuccessfulCopy(@TempDir Path dir) throws Exception {
        try (SqlTestDatabases.Target src = SqlTestDatabases.sqlite(dir, "source.db");
             SqlTestDatabases.Target dst = SqlTestDatabases.sqlite(dir, "target.db");
             Connection connection = src.open(); Statement stmt = connection.createStatement()) {
            stmt.execute("CREATE TABLE grim_players (uuid BLOB PRIMARY KEY)");
            stmt.execute("INSERT INTO grim_players VALUES (x'ABCD')");
            BackendToBackendCopier copier = new BackendToBackendCopier(src.backend(), dst.backend());
            BackendException error = assertThrows(BackendException.class, () -> copier.run(n -> {}));
            assertTrue(error.getMessage().contains("Malformed or legacy ID in grim_players"));
        }
    }

    @Test
    void directBatchRollsBackWhenLeaseChangesBeforeCommit(@TempDir Path dir) throws Exception {
        try (SqlTestDatabases.Target src = SqlTestDatabases.sqlite(dir, "source.db");
             SqlTestDatabases.Target dst = SqlTestDatabases.sqlite(dir, "target.db")) {
            insertViolation(src.backend());
            EventStream<ViolationEvent, ViolationRecord> kind = BuiltinStores.VIOLATIONS.kind();
            KindAdapter<EventStream<ViolationEvent, ViolationRecord>> target = dst.backend().adapterFor(kind).orElseThrow();
            target.ensureStore(BuiltinStores.VIOLATIONS_ID, kind);
            ServerOwnershipGate gate = new ServerOwnershipGate(true);
            gate.open(UUID.randomUUID(), UUID.randomUUID(), 60_000, 0);
            long lease = gate.activeLeaseGeneration();
            try (Connection c = dst.backend().unwrap(DataSource.class).orElseThrow().getConnection();
                 Statement stmt = c.createStatement()) {
                Function.create(c.unwrap(SQLiteConnection.class), "replace_lease", new Function() {
                    @Override protected void xFunc() {
                        gate.open(UUID.randomUUID(), UUID.randomUUID(), 60_000, 0);
                    }
                });
                stmt.execute("CREATE TRIGGER handoff AFTER INSERT ON grim_violations BEGIN SELECT replace_lease(); END");
            }
            BackendToBackendCopier copier = new BackendToBackendCopier(src.backend(), dst.backend(), () -> {
                if (!gate.allowWrites(lease)) throw new IllegalStateException("lost ownership");
            });
            assertThrows(BackendException.class, () -> copier.run(n -> {}));
            assertTrue(gate.activeLeaseGeneration() > lease);
            assertEquals(0L, target.execute(BuiltinStores.VIOLATIONS_ID, kind, BuiltinStores.VIOLATIONS.count("check_id", 7)));
        }
    }

    @Test
    void refusesRedisRetryEvenWithoutTimeIndex(@TempDir Path dir) throws Exception {
        RedisBackend redis = (RedisBackend) SqlTestDatabases.redis(new SqlTestDatabases.Logs());
        try (SqlTestDatabases.Target src = SqlTestDatabases.sqlite(dir, "source.db");
             Jedis jedis = redis.unwrap(JedisPool.class).orElseThrow().getResource()) {
            insertCheck(src.backend(), "movement", 7, "Movement");
            insertCheck(redis, "movement", 7, "Movement");
            insertViolation(src.backend());
            BackendToBackendCopier copier = new BackendToBackendCopier(src.backend(), redis);
            assertEquals(1, copier.run(n -> {}).violations());
            jedis.del(redis.keyPrefix() + BuiltinStores.VIOLATIONS_ID.physicalName() + ":__idx:time");
            BackendException error = assertThrows(BackendException.class, () -> copier.run(n -> {}));
            assertTrue(error.getMessage().contains("already contains violations"));
        } finally {
            redis.close();
        }
    }

    @Test
    void unsupportedRedisSourceLeavesDestinationUntouched() {
        Backend source = mock(Backend.class);
        Backend destination = mock(Backend.class);
        when(source.id()).thenReturn("redis");
        BackendToBackendCopier copier = new BackendToBackendCopier(source, destination);
        BackendException error = assertThrows(BackendException.class, () -> copier.run(n -> {}));
        assertTrue(error.getMessage().contains("Redis"));
        verifyNoInteractions(destination);
    }

    @Test
    void lostOwnershipStopsCopyBeforeCreatingDestinationStores(@TempDir Path dir) throws Exception {
        Backend src = openSqlite(dir, "source.db");
        Backend dst = openSqlite(dir, "target.db");
        try {
            AtomicInteger checks = new AtomicInteger();
            BackendToBackendCopier copier = new BackendToBackendCopier(src, dst, () -> {
                if (checks.incrementAndGet() > 1) throw new IllegalStateException("lease lost");
            });
            assertThrows(IllegalStateException.class, () -> copier.run(n -> {}));
            try (Connection c = dst.unwrap(DataSource.class).orElseThrow().getConnection();
                 Statement stmt = c.createStatement();
                 ResultSet result = stmt.executeQuery("SELECT count(*) FROM sqlite_master WHERE name='grim_checks'")) {
                assertTrue(result.next());
                assertEquals(0, result.getInt(1));
            }
        } finally {
            src.close();
            dst.close();
        }
    }

    private static SqliteBackend openSqlite(Path dir, String file) throws Exception {
        SqliteBackendConfig cfg = new SqliteBackendConfig(file, "WAL", "NORMAL", 5000, 1000, 32, TableNames.DEFAULTS);
        SqliteBackend backend = new SqliteBackend(cfg);
        Logger logger = Logger.getLogger("CopierSqlite");
        backend.init(new BackendContext() {
            @Override public BackendConfig config() { return cfg; }
            @Override public Logger logger() { return logger; }
            @Override public Path dataDirectory() { return dir; }
        });
        return backend;
    }
}
