package ac.grim.grimac.internal.storage.backend.sqlite.v2;

import ac.grim.grimac.api.storage.backend.BackendException;
import ac.grim.grimac.api.storage.event.SettingEvent;
import ac.grim.grimac.api.storage.event.ViolationEvent;
import ac.grim.grimac.api.storage.instance.ServerOwnershipGate;
import ac.grim.grimac.api.storage.model.SettingScope;
import ac.grim.grimac.internal.storage.backend.SqlTestDatabases;
import ac.grim.grimac.internal.storage.backend.sql.v2.SqlEventStreamAdapter;
import ac.grim.grimac.internal.storage.backend.sql.v2.dialect.SqliteDialect;
import ac.grim.grimac.internal.storage.core.WriteGuard;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.sqlite.SQLiteConnection;

import javax.sql.DataSource;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.logging.Logger;

import static ac.grim.grimac.api.storage.category.BuiltinStores.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class SqliteWriteGuardTest {
    @Test
    void failedRollbackDiscardsPhysicalConnection() throws Exception {
        Connection physical = mock(Connection.class);
        when(physical.getAutoCommit()).thenReturn(true);
        var writeError = new SQLException("write failed");
        var rollbackError = new SQLException("rollback failed");
        when(physical.prepareStatement(anyString())).thenThrow(writeError);
        doThrow(rollbackError).when(physical).rollback();
        var ds = new SqliteBackend.SingleConnectionDataSource(physical);
        var adapter = new SqlEventStreamAdapter(ds, new SqliteDialect(), Logger.getAnonymousLogger());
        var writer = adapter.writeHandler(VIOLATIONS_ID, VIOLATIONS.kind(), VIOLATIONS);
        var event = new ViolationEvent().id(UUID.randomUUID()).playerUuid(UUID.randomUUID())
                .sessionId(UUID.randomUUID()).checkId(1).occurredEpochMs(1L);
        var error = assertThrows(BackendException.class, () -> writer.onEvent(event, 0, true));
        assertSame(writeError, error.getCause());
        assertSame(rollbackError, writeError.getSuppressed()[0]);
        verify(physical).close();
        verify(physical, never()).setAutoCommit(true);
        assertThrows(SQLException.class, ds::getConnection);
    }

    @Test
    void revokedDuringBatchRollsBackBeforeCommit(@TempDir Path temp) throws Exception {
        try (var db = SqlTestDatabases.sqlite(temp, "rollback.db")) {
            var adapter = db.backend().adapterFor(SETTINGS.kind()).orElseThrow();
            adapter.ensureStore(SETTINGS_ID, SETTINGS.kind());
            var active = new AtomicBoolean(true);
            var ds = db.backend().unwrap(DataSource.class).orElseThrow();
            try (Connection c = ds.getConnection()) {
                c.unwrap(SQLiteConnection.class).addUpdateListener((type, database, table, rowId) -> active.set(false));
            }
            var op = SETTINGS.putAll(SettingScope.PLAYER, "p", Map.of("a", new byte[]{1}, "b", new byte[]{2}));
            assertThrows(IllegalStateException.class, () -> WriteGuard.run(() -> {
                if (!active.get()) throw new IllegalStateException("revoked");
            }, () -> adapter.execute(SETTINGS_ID, SETTINGS.kind(), op)));
            assertFalse(active.get());
            assertEquals(0L, adapter.execute(SETTINGS_ID, SETTINGS.kind(), SETTINGS.count(SettingScope.PLAYER, "p")));
            adapter.execute(SETTINGS_ID, SETTINGS.kind(), op);
            assertEquals(2L, adapter.execute(SETTINGS_ID, SETTINGS.kind(), SETTINGS.count(SettingScope.PLAYER, "p")));
        }
    }

    @Test
    void writerWaitingOnConnectionCannotUseReplacementLease(@TempDir Path temp) throws Exception {
        try (var db = SqlTestDatabases.sqlite(temp, "waiting.db")) {
            var adapter = db.backend().adapterFor(SETTINGS.kind()).orElseThrow();
            adapter.ensureStore(SETTINGS_ID, SETTINGS.kind());
            var handler = adapter.writeHandler(SETTINGS_ID, SETTINGS.kind(), SETTINGS);
            var event = new SettingEvent().scope(SettingScope.PLAYER).scopeKey("p").key("setting").value(new byte[]{1});
            var source = db.backend().unwrap(DataSource.class).orElseThrow();
            var gate = new ServerOwnershipGate(true);
            gate.open(UUID.randomUUID(), UUID.randomUUID(), 30_000L, 0L);
            long generation = gate.activeLeaseGeneration();
            CountDownLatch admitted = new CountDownLatch(1);
            var task = new FutureTask<Void>(() -> {
                WriteGuard.run(() -> {
                    if (!gate.allowWrites(generation)) throw new IllegalStateException("expired");
                }, () -> {
                    admitted.countDown();
                    handler.onEvent(event, 0, true);
                });
                return null;
            });
            try (Connection held = source.getConnection()) {
                new Thread(task, "guarded-settings-writer").start();
                assertTrue(admitted.await(5, TimeUnit.SECONDS));
                gate.close("expired");
                gate.open(UUID.randomUUID(), UUID.randomUUID(), 30_000L, 0L);
            }
            assertInstanceOf(IllegalStateException.class,
                    assertThrows(ExecutionException.class, () -> task.get(5, TimeUnit.SECONDS)).getCause());
            assertEquals(0L, adapter.execute(SETTINGS_ID, SETTINGS.kind(), SETTINGS.count(SettingScope.PLAYER, "p")));
        }
    }

    @Test
    void illegalKeysRejectAnEntireBulkUpdateAndDirectWrite(@TempDir Path temp) throws Exception {
        try (var db = SqlTestDatabases.sqlite(temp, "validation.db")) {
            var adapter = db.backend().adapterFor(SETTINGS.kind()).orElseThrow();
            adapter.ensureStore(SETTINGS_ID, SETTINGS.kind());
            var handler = adapter.writeHandler(SETTINGS_ID, SETTINGS.kind(), SETTINGS);
            for (String invalid : new String[]{"", ".key", "$prefix", "bad\0key"}) {
                var event = new SettingEvent().scope(SettingScope.PLAYER).scopeKey("p").key(invalid).value(new byte[]{1});
                assertThrows(IllegalArgumentException.class, () -> handler.onEvent(event, 0, true));
                var put = SETTINGS.putAll(SettingScope.PLAYER, "p", Map.of("valid", new byte[]{1}, invalid, new byte[]{2}));
                assertThrows(IllegalArgumentException.class, () -> adapter.execute(SETTINGS_ID, SETTINGS.kind(), put));
            }
            assertEquals(0L, adapter.execute(SETTINGS_ID, SETTINGS.kind(), SETTINGS.count(SettingScope.PLAYER, "p")));
        }
    }
}
