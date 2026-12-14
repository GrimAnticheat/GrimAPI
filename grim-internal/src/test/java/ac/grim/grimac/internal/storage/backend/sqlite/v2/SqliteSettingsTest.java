package ac.grim.grimac.internal.storage.backend.sqlite.v2;

import ac.grim.grimac.api.storage.backend.BackendConfig;
import ac.grim.grimac.api.storage.backend.BackendContext;
import ac.grim.grimac.api.storage.config.TableNames;
import ac.grim.grimac.api.storage.event.ViolationEvent;
import ac.grim.grimac.api.storage.event.SessionEvent;
import ac.grim.grimac.internal.storage.backend.sqlite.SqliteBackendConfig;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import javax.sql.DataSource;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.UUID;
import java.util.logging.Logger;

import static ac.grim.grimac.api.storage.category.BuiltinStores.*;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** databases/sqlite.yml's journal-mode, synchronous-mode and cache-pages reach the connection. */
@DisplayName("SQLite backend applies its configured settings")
class SqliteSettingsTest {

    @Test
    void perBackendCapFlushesBothKindsBeforeEndOfBatch(@TempDir Path dir) throws Exception {
        var config = new SqliteBackendConfig("batch.db", "WAL", "NORMAL", 5000, 1000, 1, TableNames.DEFAULTS);
        var backend = new SqliteBackend(config);
        backend.init(new BackendContext() {
            @Override public Logger logger() { return Logger.getAnonymousLogger(); }
            @Override public Path dataDirectory() { return dir; }
            @Override public BackendConfig config() { return config; }
        });
        try {
            var sessions = backend.adapterFor(SESSIONS.kind()).orElseThrow();
            var violations = backend.adapterFor(VIOLATIONS.kind()).orElseThrow();
            sessions.ensureStore(SESSIONS_ID, SESSIONS.kind());
            violations.ensureStore(VIOLATIONS_ID, VIOLATIONS.kind());
            UUID session = UUID.randomUUID();
            UUID player = UUID.randomUUID();
            sessions.writeHandler(SESSIONS_ID, SESSIONS.kind(), SESSIONS).onEvent(
                    new SessionEvent().sessionId(session).playerUuid(player).startedEpochMs(1L).lastActivityEpochMs(2L), 0, false);
            violations.writeHandler(VIOLATIONS_ID, VIOLATIONS.kind(), VIOLATIONS).onEvent(
                    new ViolationEvent().id(UUID.randomUUID()).playerUuid(player).sessionId(session)
                            .checkId(1).occurredEpochMs(1L), 0, false);
            assertTrue(sessions.execute(SESSIONS_ID, SESSIONS.kind(), SESSIONS.getById(session)).isPresent());
            assertEquals(1L, violations.execute(VIOLATIONS_ID, VIOLATIONS.kind(), VIOLATIONS.count("session_id", session)));
        } finally {
            backend.close();
        }
    }

    @Test
    void configuredSettingsApply(@TempDir Path dir) throws Exception {
        assertSettings(dir, new SqliteBackendConfig("a.db", "delete", "FULL", 5000, 1234, 256, TableNames.DEFAULTS),
            "delete", 2, 1234);
    }

    @Test
    void defaultsAndUnknownValues(@TempDir Path dir) throws Exception {
        assertSettings(dir, SqliteBackendConfig.defaults("b.db"), "wal", 1, 10_000);
        assertSettings(dir, new SqliteBackendConfig("c.db", "WAL; DROP TABLE x", "sometimes", 5000, 0, 256,
            TableNames.DEFAULTS), "wal", 1, -2000);
    }

    private static void assertSettings(Path dir, SqliteBackendConfig cfg, String journal, int synchronous,
                                       int cachePages) throws Exception {
        SqliteBackend backend = new SqliteBackend(cfg);
        backend.init(new BackendContext() {
            @Override public Logger logger() { return Logger.getAnonymousLogger(); }
            @Override public Path dataDirectory() { return dir; }
            @Override public BackendConfig config() { return cfg; }
        });
        try (Connection c = backend.unwrap(DataSource.class).orElseThrow().getConnection();
             Statement s = c.createStatement()) {
            assertEquals(journal, value(s, "PRAGMA journal_mode"));
            assertEquals(String.valueOf(synchronous), value(s, "PRAGMA synchronous"));
            assertEquals(String.valueOf(cachePages), value(s, "PRAGMA cache_size"));
        } finally {
            backend.close();
        }
    }

    private static String value(Statement s, String sql) throws Exception {
        try (ResultSet rs = s.executeQuery(sql)) {
            rs.next();
            return rs.getString(1);
        }
    }
}
