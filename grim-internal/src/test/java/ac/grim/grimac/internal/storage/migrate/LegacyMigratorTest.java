package ac.grim.grimac.internal.storage.migrate;

import ac.grim.grimac.api.storage.backend.Backend;
import ac.grim.grimac.api.storage.backend.BackendException;
import ac.grim.grimac.api.storage.config.WritePathConfig;
import ac.grim.grimac.internal.storage.backend.SqlTestDatabases;
import ac.grim.grimac.internal.storage.checks.CheckRegistry;
import ac.grim.grimac.internal.storage.checks.DataStoreCheckCatalogPersistence;
import ac.grim.grimac.internal.storage.core.DataStoreImpl;
import ac.grim.grimac.internal.storage.core.V2Routes;
import ac.grim.grimac.internal.storage.util.UuidCodec;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;

import static ac.grim.grimac.api.storage.category.BuiltinStores.*;
import static org.junit.jupiter.api.Assertions.*;

class LegacyMigratorTest {
    private SqlTestDatabases.Target target;
    private DataStoreImpl store;
    private String source;
    private LegacyMigrator migrator;
    private CheckRegistry registry;

    @BeforeEach
    void prepare(@TempDir Path dir) throws Exception {
        source = "jdbc:sqlite:" + dir.resolve("legacy.db");
        try (Connection c = DriverManager.getConnection(source); Statement stmt = c.createStatement()) {
            for (String column : List.of("server_name", "check_name_string", "grim_version_string",
                    "client_brand_string", "client_version_string", "server_version_string")) {
                String table = "grim_history_" + column.replace("grim_", "").replace("_string", "")
                        .replace("server_name", "server") + "s";
                stmt.execute("CREATE TABLE " + table + " (id INTEGER PRIMARY KEY," + column + " TEXT)");
                stmt.execute("INSERT INTO " + table + " VALUES (1,'sample')");
            }
            stmt.execute("CREATE TABLE grim_history_violations (id INTEGER PRIMARY KEY, server_id, uuid BLOB, "
                    + "check_name_id, verbose, vl, created_at, grim_version_id, client_brand_id, client_version_id, server_version_id)");
            try (PreparedStatement ps = c.prepareStatement(
                    "INSERT INTO grim_history_violations VALUES (?,1,?,1,'flag',1,123,1,1,1,1)")) {
                // All equal timestamps. The last player's ID sorts below every ID from the first page.
                for (int id = 1; id <= 1001; id++) {
                    ps.setInt(1, id);
                    ps.setBytes(2, UuidCodec.toBytes(new UUID(0L, id == 1 ? 2L : 1L)));
                    ps.addBatch();
                }
                ps.executeBatch();
            }
        }
        target = SqlTestDatabases.sqlite(dir, "history.db");
        Backend backend = target.backend();
        backend.adapterFor(SESSIONS.kind()).orElseThrow().ensureStore(SESSIONS_ID, SESSIONS.kind());
        backend.adapterFor(PLAYER_IDENTITIES.kind()).orElseThrow().ensureStore(PLAYER_IDENTITIES_ID, PLAYER_IDENTITIES.kind());
        backend.adapterFor(CHECK_CATALOG.kind()).orElseThrow().ensureStore(CHECK_CATALOG_ID, CHECK_CATALOG.kind());
        backend.adapterFor(SETTINGS.kind()).orElseThrow().ensureStore(SETTINGS_ID, SETTINGS.kind());
        backend.adapterFor(VIOLATIONS.kind()).orElseThrow().ensureStore(VIOLATIONS_ID, VIOLATIONS.kind());
        store = new DataStoreImpl(WritePathConfig.defaults(), target.logs().logger()).withV2Routes(V2Routes.builder()
                .register(CHECK_CATALOG, CHECK_CATALOG_ID, CHECK_CATALOG.kind(), backend).build());
        store.start();
        registry = new CheckRegistry(new DataStoreCheckCatalogPersistence(List.of(), store, target.logs().logger()));
        registry.reload();
        migrator = new LegacyMigrator(new V0Reader(source), backend, registry, 60_000L, target.logs().logger());
    }

    @AfterEach
    void close() throws Exception {
        if (store != null) store.flushAndClose(2000L);
        if (target != null) target.close();
    }

    @Test
    void interruptedImportResumesWithoutLosingAPlayerAndDeletesOnlyOnRequest() throws Exception {
        assertThrows(BackendException.class, () -> migrator.run(count -> { throw new IllegalStateException("stop"); }));
        assertEquals(7, tables());
        migrator.run(count -> {});
        assertEquals(7, tables());
        assertRows();
        assertEquals(1001, migrator.run(count -> {}, () -> {}, true).rowsVerified());
        assertEquals(0, tables());
        assertRows();
    }

    @Test
    void cleanupRechecksTheDestinationAfterAnEarlierSuccess() throws Exception {
        migrator.run(count -> {});
        try (Connection c = target.open(); Statement stmt = c.createStatement()) {
            stmt.executeUpdate("UPDATE grim_violations SET verbose = 'changed'");
        }
        assertThrows(BackendException.class, () -> migrator.run(count -> {}, () -> {}, true));
        assertEquals(7, tables());
    }

    @Test
    void losingOwnershipStopsCleanupAndKeepsSourceRetryable() throws Exception {
        AtomicBoolean valid = new AtomicBoolean(true);
        assertThrows(BackendException.class, () -> migrator.run(count -> valid.set(false), () -> {
            if (!valid.get()) throw new IllegalStateException("revoked");
        }, true));
        assertEquals(7, tables());
        migrator.run(count -> {}, () -> {}, true);
        assertRows();
        assertEquals(0, tables());
    }

    @Test
    void sourceAppendDuringImportDoesNotDropAnything() throws Exception {
        try (Connection c = DriverManager.getConnection(source); Statement stmt = c.createStatement()) {
            AtomicBoolean appended = new AtomicBoolean();
            assertThrows(BackendException.class, () -> migrator.run(count -> {
                if (appended.getAndSet(true)) return;
                try {
                    stmt.executeUpdate("INSERT INTO grim_history_violations SELECT 1002, server_id, uuid, check_name_id,"
                            + "verbose, vl, created_at, grim_version_id, client_brand_id, client_version_id, server_version_id "
                            + "FROM grim_history_violations WHERE id=1");
                } catch (java.sql.SQLException error) {
                    throw new AssertionError(error);
                }
            }, () -> {}, true));
            assertTrue(appended.get());
        }
        assertEquals(7, tables());
        assertEquals(1002, migrator.run(count -> {}, () -> {}, true).rowsVerified());
        assertEquals(0, tables());
    }

    @Test
    void contextChangeSplitsAPlayerSessionAndSurvivesCleanup() throws Exception {
        try (Connection c = DriverManager.getConnection(source); Statement stmt = c.createStatement()) {
            stmt.execute("INSERT INTO grim_history_client_brands VALUES (2,'new brand')");
            stmt.execute("UPDATE grim_history_violations SET client_brand_id=2 WHERE id=1001");
        }
        assertEquals(1001, migrator.run(count -> {}, () -> {}, true).rowsVerified());
        assertEquals(0, tables());
        try (Connection c = target.open(); Statement stmt = c.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT count(*), count(DISTINCT client_brand) FROM grim_sessions")) {
            assertTrue(rs.next());
            assertEquals(3, rs.getInt(1));
            assertEquals(2, rs.getInt(2));
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"UPDATE grim_history_servers SET server_name='other'",
            "UPDATE grim_history_client_versions SET client_version_string='another unknown version'"})
    void changedContextAfterImportStopsCleanup(String edit) throws Exception {
        migrator.run(count -> {});
        try (Connection c = DriverManager.getConnection(source); Statement stmt = c.createStatement()) {
            stmt.execute(edit);
        }
        assertThrows(BackendException.class, () -> migrator.run(count -> {}, () -> {}, true));
        assertEquals(7, tables());
    }

    @Test
    void replacingTheSourceCannotReuseACompletedCheckpoint(@TempDir Path temp) throws Exception {
        migrator.run(count -> {});
        Path other = temp.resolve("other.db");
        try (Connection c = DriverManager.getConnection(source); Statement stmt = c.createStatement()) {
            stmt.execute("VACUUM INTO '" + other.toString().replace("'", "''") + "'");
        }
        LegacyMigrator replacement = new LegacyMigrator(new V0Reader("jdbc:sqlite:" + other),
                target.backend(), registry, 60_000L, target.logs().logger());
        assertThrows(BackendException.class, () -> replacement.run(count -> {}));
        assertRows();
    }

    @Test
    void correctedPlayerOnRetryCannotReassignPersistedSessions() throws Exception {
        assertThrows(BackendException.class, () -> migrator.run(count -> { throw new IllegalStateException("stop"); }));
        try (Connection c = DriverManager.getConnection(source); Statement stmt = c.createStatement()) {
            stmt.execute("UPDATE grim_history_violations SET uuid=zeroblob(16) WHERE id>1");
        }
        assertThrows(BackendException.class, () -> migrator.run(count -> {}, () -> {}, true));
        assertEquals(7, tables());
        try (Connection c = target.open(); Statement stmt = c.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT count(*) FROM grim_sessions WHERE player_uuid=zeroblob(16)")) {
            assertTrue(rs.next());
            assertEquals(0, rs.getInt(1));
        }
    }

    private int tables() throws Exception {
        try (Connection c = DriverManager.getConnection(source); Statement stmt = c.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT count(*) FROM sqlite_master WHERE type='table' AND name LIKE 'grim_history_%'")) {
            assertTrue(rs.next());
            return rs.getInt(1);
        }
    }

    private void assertRows() throws Exception {
        try (Connection c = target.open(); Statement stmt = c.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT count(*), count(DISTINCT player_uuid), count(DISTINCT session_id) FROM grim_violations")) {
            assertTrue(rs.next());
            assertEquals(1001, rs.getInt(1));
            assertEquals(2, rs.getInt(2));
            assertEquals(2, rs.getInt(3));
        }
    }
}
