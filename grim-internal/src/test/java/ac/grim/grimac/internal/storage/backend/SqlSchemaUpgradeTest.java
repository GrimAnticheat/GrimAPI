package ac.grim.grimac.internal.storage.backend;

import ac.grim.grimac.api.storage.backend.BackendException;
import ac.grim.grimac.api.storage.registry.StoreId;
import ac.grim.grimac.internal.storage.util.UuidCodec;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.UUID;

import static ac.grim.grimac.api.storage.category.BuiltinStores.SESSIONS;
import static ac.grim.grimac.api.storage.category.BuiltinStores.VIOLATIONS;
import static org.junit.jupiter.api.Assertions.*;

class SqlSchemaUpgradeTest {
    @Test
    void postgresConvertsOnlyTheVisibleTableAndPreservesConstraints() throws Exception {
        String table = SqlTestDatabases.uniqueTable("sessions");
        String other = SqlTestDatabases.uniqueTable("other");
        UUID session = UUID.randomUUID();
        UUID player = UUID.randomUUID();
        try (var db = SqlTestDatabases.postgres(); Connection c = db.open(); Statement s = c.createStatement()) {
            var id = StoreId.grim(table);
            var adapter = db.backend().adapterFor(SESSIONS.kind()).orElseThrow();
            s.executeUpdate("CREATE SCHEMA " + other);
            try {
                s.executeUpdate("CREATE TABLE " + other + "." + table + " (session_id UUID, startup_id UUID)");
                s.executeUpdate("CREATE TABLE " + table + " (session_id BYTEA PRIMARY KEY, player_uuid BYTEA NOT NULL,"
                        + " started_at BIGINT NOT NULL, last_activity BIGINT NOT NULL, closed_at BIGINT,"
                        + " client_version_pvn INTEGER NOT NULL DEFAULT -1, instance_id BYTEA, extra TEXT)");
                s.executeUpdate("CREATE INDEX " + table + "_by_player ON " + table + " (player_uuid, started_at DESC)");
                try (PreparedStatement ps = c.prepareStatement("INSERT INTO " + table
                        + " (session_id, player_uuid, started_at, last_activity, extra) VALUES (?, ?, 1, 2, 'kept')")) {
                    ps.setBytes(1, UuidCodec.toBytes(session));
                    ps.setBytes(2, UuidCodec.toBytes(player));
                    ps.executeUpdate();
                }
                // V2 binds a native UUID in its production getById path.
                assertThrows(BackendException.class, () -> adapter.execute(id, SESSIONS.kind(), SESSIONS.getById(session)));
                adapter.ensureStore(id, SESSIONS.kind());
                adapter.ensureStore(id, SESSIONS.kind());
                var row = adapter.execute(id, SESSIONS.kind(), SESSIONS.getById(session)).orElseThrow();
                assertEquals(player, row.playerUuid());
                assertNull(row.instanceId());
                assertNull(row.startupId());
                assertEquals(1L, adapter.execute(id, SESSIONS.kind(), SESSIONS.countByIndex("by_player_started", player)));
                try (ResultSet rs = s.executeQuery("SELECT extra, pg_typeof(instance_id)::text,"
                        + " to_regclass('" + table + "_by_player') IS NOT NULL FROM " + table)) {
                    assertTrue(rs.next());
                    assertEquals("kept", rs.getString(1));
                    assertEquals("uuid", rs.getString(2));
                    assertTrue(rs.getBoolean(3));
                }
                assertEquals("23505", assertThrows(SQLException.class,
                        () -> s.executeUpdate("INSERT INTO " + table + " SELECT * FROM " + table)).getSQLState());
                assertEquals("23502", assertThrows(SQLException.class,
                        () -> s.executeUpdate("UPDATE " + table + " SET player_uuid = NULL")).getSQLState());
                try (ResultSet rs = s.executeQuery("SELECT * FROM " + other + "." + table + " WHERE 1=0")) {
                    assertEquals(2, rs.getMetaData().getColumnCount());
                }
            } finally {
                s.executeUpdate("DROP TABLE IF EXISTS " + table);
                s.executeUpdate("DROP TABLE IF EXISTS " + other + "." + table);
                s.executeUpdate("DROP SCHEMA " + other);
            }
        }
    }

    @Test
    void postgresConvertsViolationsTogetherOrLeavesEveryColumnUntouched() throws Exception {
        String table = SqlTestDatabases.uniqueTable("violations");
        UUID event = UUID.randomUUID();
        UUID session = UUID.randomUUID();
        UUID player = UUID.randomUUID();
        try (var db = SqlTestDatabases.postgres(); Connection c = db.open(); Statement s = c.createStatement()) {
            var id = StoreId.grim(table);
            var adapter = db.backend().adapterFor(VIOLATIONS.kind()).orElseThrow();
            s.executeUpdate("CREATE TABLE " + table + " (id BYTEA PRIMARY KEY, session_id BYTEA NOT NULL,"
                    + " player_uuid BYTEA NOT NULL, check_id INTEGER NOT NULL, vl DOUBLE PRECISION NOT NULL,"
                    + " occurred_at BIGINT NOT NULL, \"verbose\" TEXT, verbose_format INTEGER NOT NULL)");
            try {
                try (PreparedStatement ps = c.prepareStatement("INSERT INTO " + table
                        + " VALUES (?, ?, ?, 1, 2.0, 3, 'original', 0)")) {
                    ps.setBytes(1, UuidCodec.toBytes(event));
                    ps.setBytes(2, UuidCodec.toBytes(session));
                    ps.setBytes(3, new byte[]{1, 2});
                    ps.executeUpdate();
                }
                assertThrows(BackendException.class, () -> adapter.ensureStore(id, VIOLATIONS.kind()));
                try (ResultSet rs = s.executeQuery("SELECT id, session_id, player_uuid FROM " + table)) {
                    assertTrue(rs.next());
                    for (int i = 1; i <= 3; i++) assertEquals("bytea", rs.getMetaData().getColumnTypeName(i));
                    assertArrayEquals(UuidCodec.toBytes(event), rs.getBytes(1));
                    assertArrayEquals(new byte[]{1, 2}, rs.getBytes(3));
                }
                try (PreparedStatement ps = c.prepareStatement("UPDATE " + table + " SET player_uuid = ?")) {
                    ps.setBytes(1, UuidCodec.toBytes(player));
                    ps.executeUpdate();
                }
                adapter.ensureStore(id, VIOLATIONS.kind());
                var rows = adapter.execute(id, VIOLATIONS.kind(), VIOLATIONS.page("session_id", session, null, 2)).items();
                assertEquals(1, rows.size());
                assertEquals(event, rows.get(0).id());
                assertEquals(player, rows.get(0).playerUuid());
                assertEquals("original", rows.get(0).verbose());
            } finally {
                s.executeUpdate("DROP TABLE " + table);
            }
        }
    }

    @Test void postgresNumericId() throws Exception {
        try (var db = SqlTestDatabases.postgres()) { assertNumericIdRefused(db); }
    }

    @Test void mysqlNumericId() throws Exception {
        try (var db = SqlTestDatabases.mysql()) { assertNumericIdRefused(db); }
    }

    private static void assertNumericIdRefused(SqlTestDatabases.Target db) throws Exception {
        String table = SqlTestDatabases.uniqueTable("old_violations");
        var adapter = db.backend().adapterFor(VIOLATIONS.kind()).orElseThrow();
        try (Connection c = db.open(); Statement s = c.createStatement()) {
            s.executeUpdate("CREATE TABLE " + table + " (id BIGINT PRIMARY KEY, occurred_at BIGINT NOT NULL)");
            try {
                s.executeUpdate("INSERT INTO " + table + " VALUES (101, 42)");
                var error = assertThrows(BackendException.class, () -> adapter.ensureStore(StoreId.grim(table), VIOLATIONS.kind()));
                String migration = db.dialect().name().equals("postgres") ? "schema v8" : "schema v9";
                assertTrue(error.getMessage().contains(migration), error::getMessage);
                try (ResultSet rs = s.executeQuery("SELECT * FROM " + table)) {
                    assertTrue(rs.next());
                    assertEquals(2, rs.getMetaData().getColumnCount());
                    assertEquals(101, rs.getLong("id"));
                    assertEquals(42, rs.getLong("occurred_at"));
                }
            } finally {
                s.executeUpdate("DROP TABLE " + table);
            }
        }
    }
}
