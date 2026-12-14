package ac.grim.grimac.internal.storage.backend;

import ac.grim.grimac.api.storage.backend.KindAdapter;
import ac.grim.grimac.api.storage.event.ViolationEvent;
import ac.grim.grimac.api.storage.kind.DataKind;
import ac.grim.grimac.api.storage.kind.EventStream;
import ac.grim.grimac.api.storage.model.ViolationRecord;
import ac.grim.grimac.api.storage.registry.StoreId;
import ac.grim.grimac.internal.storage.backend.sql.v2.dialect.SqlDialect;
import ac.grim.grimac.internal.storage.category.V2BuiltinKinds;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.logging.Level;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The pool's read timeout bounds a query, and a schema change on a large table is not a query: building an index
 * takes as long as the table is big. With the timeout applied to it, an index that takes longer was cut off on the
 * client, reported as "could not create index", and tried again at every start while the server may have gone on
 * building it. A start has to wait for its schema changes however long they take, and every other use of the pool
 * has to stay bounded.
 */
@DisplayName("schema changes at startup are not cut off by the read timeout")
class SchemaReadTimeoutIntegrationTest {

    // The pool's read timeout, and how long the index has to wait: several times it
    private static final int READ_TIMEOUT_MS = 1_000;
    private static final long BLOCKED_MS = 3_500;

    @Test
    void postgres() throws Exception {
        try (SqlTestDatabases.Target db = SqlTestDatabases.postgres(READ_TIMEOUT_MS)) {
            scenario(db);
        }
    }

    @Test
    void mysql() throws Exception {
        try (SqlTestDatabases.Target db = SqlTestDatabases.mysql(READ_TIMEOUT_MS)) {
            scenario(db);
        }
    }

    private static void scenario(SqlTestDatabases.Target db) throws Exception {
        EventStream<ViolationEvent, ViolationRecord> violations = V2BuiltinKinds.violations();
        SqlDialect d = db.dialect();
        boolean mysql = d.name().equals("mysql");
        String table = SqlTestDatabases.uniqueTable("srt_violations");
        String index = "idx_" + table + "_session_id";
        try {
            ensure(db, violations, table);
            // A table with rows that has lost a default index, as one made before the index existed has
            try (Connection c = db.open(); Statement s = c.createStatement()) {
                String uuid = mysql ? "UNHEX('018F0000000070008000000000000001')" : "'018f0000-0000-7000-8000-000000000001'";
                s.executeUpdate("INSERT INTO " + d.quoteIdentifier(table) + " (" + d.quoteIdentifier("id") + ", "
                    + d.quoteIdentifier("session_id") + ", " + d.quoteIdentifier("player_uuid") + ", "
                    + d.quoteIdentifier("check_id") + ", " + d.quoteIdentifier("vl") + ", "
                    + d.quoteIdentifier("occurred_at") + ", " + d.quoteIdentifier("verbose_format")
                    + ") VALUES (" + uuid + ", " + uuid + ", " + uuid + ", 1, 1, 1, 0)");
                s.executeUpdate("DROP INDEX " + d.quoteIdentifier(index) + (mysql ? " ON " + d.quoteIdentifier(table) : ""));
            }
            db.logs().clear();

            // Another session holds the table for longer than the read timeout, as a long index build does: the
            // statements that put the index back wait on the server for all of it
            CountDownLatch held = new CountDownLatch(1);
            AtomicReference<Throwable> holderFailure = new AtomicReference<>();
            Thread holder = new Thread(() -> {
                try (Connection c = db.open(); Statement s = c.createStatement()) {
                    if (mysql) {
                        s.execute("LOCK TABLES " + d.quoteIdentifier(table) + " WRITE");
                    } else {
                        c.setAutoCommit(false);
                        s.execute("LOCK TABLE " + d.quoteIdentifier(table) + " IN ACCESS EXCLUSIVE MODE");
                    }
                    held.countDown();
                    Thread.sleep(BLOCKED_MS);
                    if (mysql) s.execute("UNLOCK TABLES"); else c.commit();
                } catch (Throwable t) {
                    holderFailure.set(t);
                    held.countDown();
                }
            }, "srt-lock-holder");
            holder.start();
            assertTrue(held.await(10, TimeUnit.SECONDS), "the table was never locked");

            long started = System.nanoTime();
            ensure(db, violations, table);
            long waitedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);
            holder.join();
            assertEquals(null, holderFailure.get(), db.label() + ": holding the table failed");

            assertTrue(waitedMs >= READ_TIMEOUT_MS * 2L, db.label() + ": the index was not waited for (" + waitedMs + " ms)");
            assertEquals(List.of(), db.logs().messages(Level.WARNING), db.label() + ": the index was put back without a warning");
            assertTrue(indexes(db, table).contains(index.toLowerCase(Locale.ROOT)), db.label() + ": " + index + " is back: " + indexes(db, table));

            // The pool is as bounded as before: a query that takes longer than the read timeout is still cut off
            DataSource ds = db.backend().unwrap(DataSource.class).orElseThrow();
            for (int i = 0; i < 3; i++) {
                try (Connection c = ds.getConnection(); Statement s = c.createStatement()) {
                    assertThrows(SQLException.class, () -> s.execute(mysql ? "SELECT SLEEP(3)" : "SELECT pg_sleep(3)"),
                        db.label() + ": a pooled query outlasted the read timeout");
                }
            }
        } finally {
            try (Connection c = db.open(); Statement s = c.createStatement()) {
                s.executeUpdate("DROP TABLE IF EXISTS " + d.quoteIdentifier(table));
            }
        }
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private static void ensure(SqlTestDatabases.Target db, Object kind, String table) throws Exception {
        KindAdapter adapter = (KindAdapter) db.backend().adapterFor((DataKind) kind).orElseThrow();
        adapter.ensureStore(StoreId.grim(table), (DataKind) kind);
    }

    private static List<String> indexes(SqlTestDatabases.Target db, String table) throws SQLException {
        List<String> names = new ArrayList<>();
        try (Connection c = db.open()) {
            for (IndexCoverage.Existing existing : db.dialect().existingIndexes(c, table)) {
                names.add(existing.name().toLowerCase(Locale.ROOT));
            }
        }
        return names;
    }
}
