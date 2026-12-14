package ac.grim.grimac.internal.storage.backend;

import ac.grim.grimac.api.storage.backend.BackendException;
import ac.grim.grimac.api.storage.backend.StorageEventHandler;
import ac.grim.grimac.api.storage.category.BuiltinStores;
import ac.grim.grimac.api.storage.event.ViolationEvent;
import ac.grim.grimac.api.storage.model.VerboseFormat;
import ac.grim.grimac.internal.storage.backend.sql.v2.SqlEventStreamAdapter;
import ac.grim.grimac.internal.storage.backend.sql.v2.dialect.SqliteDialect;
import ac.grim.grimac.internal.storage.category.V2BuiltinKinds;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import javax.sql.DataSource;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Exercise the production SQLite connection across categories and count failed writes.
 */
@DisplayName("SQLite write failures are counted and rate-limited")
class SqliteWriteFailureIntegrationTest {

    @Test
    void cleanupFailureCannotHideTheFailedBatch() throws Exception {
        DataSource source = mock(DataSource.class);
        Connection connection = mock(Connection.class);
        when(source.getConnection()).thenReturn(connection);
        when(connection.getAutoCommit()).thenReturn(true);
        SQLException original = new SQLException("write failed");
        SQLException reset = new SQLException("connection reset failed");
        when(connection.prepareStatement(anyString())).thenThrow(original);
        doThrow(reset).when(connection).setAutoCommit(true);

        SqlEventStreamAdapter adapter = new SqlEventStreamAdapter(source, new SqliteDialect(), Logger.getAnonymousLogger());
        StorageEventHandler<ViolationEvent> handler = adapter.writeHandler(
                BuiltinStores.VIOLATIONS_ID, V2BuiltinKinds.violations(), BuiltinStores.VIOLATIONS);
        ViolationEvent event = new ViolationEvent().id(UUID.randomUUID()).playerUuid(UUID.randomUUID())
                .sessionId(UUID.randomUUID()).checkId(1).occurredEpochMs(1L);
        BackendException error = assertThrows(BackendException.class, () -> handler.onEvent(event, 0, true));
        assertSame(original, error.getCause());
        assertSame(reset, original.getSuppressed()[0]);
        verify(connection).rollback();
    }

    @Test
    void concurrentCategoriesAndOperationsUseOneConnectionWithoutLosingRows(@TempDir Path dir) throws Exception {
        try (SqlTestDatabases.Target db = SqlTestDatabases.sqlite(dir, "shared-writer.db");
             V2StoreFixture f = new V2StoreFixture(db.backend(), "mixed", db.logs().logger())) {
            UUID player = UUID.randomUUID();
            for (int n = 0; n < 512; n++) {
                UUID session = UUID.randomUUID();
                f.store.submit(BuiltinStores.SESSIONS, e -> e.sessionId(session).playerUuid(player)
                        .startedEpochMs(1L).lastActivityEpochMs(2L).closedAtEpochMs(3L));
                f.store.submit(BuiltinStores.VIOLATIONS, e -> e.sessionId(session).playerUuid(player)
                        .checkId(1).vl(1).occurredEpochMs(2L).verboseFormat(VerboseFormat.TEXT));
                if (n % 64 == 0) f.session(UUID.randomUUID(), player, 1, 2);
            }
            assertEquals(0, f.store.drain(10_000L));
            assertEquals(0L, f.store.metrics().droppedOnOverflowTotal());
            assertEquals(0L, f.store.metrics().droppedOnErrorTotal());
            assertEquals(512L, f.store.execute(BuiltinStores.VIOLATIONS.count("player_uuid", player))
                    .toCompletableFuture().get(5, TimeUnit.SECONDS));
            try (Connection c = db.open(); Statement stmt = c.createStatement();
                 ResultSet rows = stmt.executeQuery("SELECT COUNT(*) FROM " + f.sessionsTable)) {
                assertTrue(rows.next());
                assertEquals(520, rows.getLong(1));
            }
        }
    }

    @Test
    void failingWritesLogOnce(@TempDir Path dir) throws Exception {
        try (SqlTestDatabases.Target db = SqlTestDatabases.sqlite(dir, "write-failure.db");
             V2StoreFixture f = new V2StoreFixture(db.backend(), "wf", db.logs().logger())) {
            try (Connection c = db.open(); Statement s = c.createStatement()) {
                s.executeUpdate("DROP TABLE " + db.dialect().quoteIdentifier(f.violationsTable));
            }
            db.logs().clear();
            UUID session = UUID.randomUUID();
            UUID player = UUID.randomUUID();
            for (int i = 0; i < 2_000; i++) {
                int n = i;
                f.store.submit(BuiltinStores.VIOLATIONS, e -> e.sessionId(session).playerUuid(player).checkId(1).vl(1)
                    .occurredEpochMs(n).verboseFormat(VerboseFormat.TEXT));
                if (i % 100 == 99) f.store.drain(5_000L);
            }
            f.store.drain(5_000L);

            assertEquals(2_000, f.store.metrics().droppedOnErrorTotal(), "count every row in the failed batches");
            List<LogRecord> warnings = db.logs().at(Level.WARNING);
            assertEquals(1, warnings.size(), db.logs().messages(Level.WARNING).toString());
            assertNotNull(warnings.get(0).getThrown());
            assertTrue(warnings.get(0).getMessage().contains("failed for violation"), warnings.get(0).getMessage());
        }
    }
}
