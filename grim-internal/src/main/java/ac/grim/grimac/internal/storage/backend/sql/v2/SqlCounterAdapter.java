package ac.grim.grimac.internal.storage.backend.sql.v2;

import ac.grim.grimac.internal.storage.core.WriteGuard;
import ac.grim.grimac.api.storage.backend.BackendException;
import ac.grim.grimac.api.storage.backend.KindAdapter;
import ac.grim.grimac.api.storage.backend.StorageEventHandler;
import ac.grim.grimac.api.storage.category.Capability;
import ac.grim.grimac.api.storage.category.Category;
import ac.grim.grimac.api.storage.kind.Counter;
import ac.grim.grimac.api.storage.kind.CounterEvent;
import ac.grim.grimac.api.storage.kind.Operation;
import ac.grim.grimac.api.storage.kind.ops.CounterOps;
import ac.grim.grimac.api.storage.registry.Migration;
import ac.grim.grimac.api.storage.registry.StoreId;
import ac.grim.grimac.internal.storage.backend.sql.v2.dialect.SqlDialect;
import ac.grim.grimac.internal.storage.util.UuidCodec;
import org.jetbrains.annotations.ApiStatus;
import org.jetbrains.annotations.NotNull;

import javax.sql.DataSource;
import java.nio.ByteBuffer;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Collection;
import java.util.EnumSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.logging.Logger;
import org.jetbrains.annotations.Nullable;

/**
 * SQL adapter for {@link Counter} stores. Each counter row is one row
 * of shape {@code (id <key_type> PRIMARY KEY, value BIGINT NOT NULL
 * DEFAULT 0)} — dense single-table layout, atomic per-key increment
 * via Postgres {@code INSERT ... ON CONFLICT ... RETURNING} (no
 * read-modify-write).
 *
 * <p>Mirrors the Mongo {@code MongoCounterAdapter} operation set:
 * GetOp, GetManyOp, IncrementByOp, SetIfHigherOp.
 *
 * <p>The ring-buffer writeHandler ingests {@link CounterEvent} deltas
 * as fire-and-forget atomic increments.
 */
@ApiStatus.Internal
public final class SqlCounterAdapter implements KindAdapter<Counter<?>> {

    // A full binary primary key fits even the 767-byte InnoDB COMPACT row-format limit.
    // A BLOB prefix index would silently alias keys that differ past the prefix.
    private static final int MYSQL_BINARY_KEY_LIMIT = 767;

    private final @NotNull DataSource ds;
    private final @NotNull SqlDialect dialect;
    private final @NotNull Logger logger;
    private final @NotNull CounterStrategy counterStrategy;

    public SqlCounterAdapter(@NotNull DataSource ds, @NotNull SqlDialect dialect,
                             @NotNull Logger logger) {
        this.ds = ds;
        this.dialect = dialect;
        this.logger = logger;
        this.counterStrategy = CounterStrategy.of(dialect, CounterSql.of(dialect));
    }

    @SuppressWarnings("unchecked")
    @Override public @NotNull Class<Counter<?>> kindType() {
        return (Class<Counter<?>>) (Class<?>) Counter.class;
    }

    @Override public @NotNull EnumSet<Capability> subcapabilities() {
        return EnumSet.of(Capability.KIND_COUNTER, Capability.ATOMIC_UPSERT);
    }

    @Override
    public void ensureStore(@NotNull StoreId id, @NotNull Counter<?> kind) throws BackendException {
        String table = dialect.quoteIdentifier(id.physicalName());
        String keyCol = keyColumnType(kind.keyType());
        String ddl = "CREATE TABLE IF NOT EXISTS " + table + " ("
            + "id " + keyCol + " PRIMARY KEY, "
            + "value BIGINT NOT NULL DEFAULT 0)";
        try (Connection c = ds.getConnection(); Statement s = c.createStatement()) {
            WriteGuard.verify();
            s.executeUpdate(ddl);
        } catch (SQLException e) {
            throw new BackendException("failed to ensure counter table " + id, e);
        }
    }

    @Override
    public void dropStore(@NotNull StoreId id, @NotNull Counter<?> kind) throws BackendException {
        try (Connection c = ds.getConnection(); Statement s = c.createStatement()) {
            WriteGuard.verify();
            s.executeUpdate("DROP TABLE IF EXISTS " + dialect.quoteIdentifier(id.physicalName()));
        } catch (SQLException e) {
            throw new BackendException("failed to drop counter table " + id, e);
        }
    }

    @Override
    public <E> @NotNull StorageEventHandler<E> writeHandler(
            @NotNull StoreId id, @NotNull Counter<?> kind, @NotNull Category<E> category) {
        String table = dialect.quoteIdentifier(id.physicalName());
        return counterStrategy.writeHandler(this, table);
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    @Override
    public <R> R execute(@NotNull StoreId id, @NotNull Counter<?> kind,
                         @NotNull Operation<R> op) throws BackendException {
        try {
            if (op instanceof CounterOps.GetOp g)         return (R) Long.valueOf(get(id, g));
            if (op instanceof CounterOps.GetManyOp g)     return (R) getMany(id, kind.keyType(), g);
            if (op instanceof CounterOps.IncrementByOp i) return (R) Long.valueOf(incrementBy(id, i));
            if (op instanceof CounterOps.SetIfHigherOp s) return (R) Long.valueOf(setIfHigher(id, s));
            throw new UnsupportedOperationException(
                "SqlCounterAdapter does not handle " + op.getClass().getName());
        } catch (SQLException e) {
            throw new BackendException("sql counter execute failed for " + op.getClass().getSimpleName(), e);
        }
    }

    @Override
    public @NotNull List<Migration<Counter<?>>> migrations(@NotNull Counter<?> kind) {
        return List.of();
    }

    // ============================== writeHandler ==============================

    private final class CounterWriteHandler<E> implements StorageEventHandler<E> {
        private final String upsertSql;
        CounterWriteHandler(String upsertSql) { this.upsertSql = upsertSql; }

        @Override
        public void onEvent(E event, long sequence, boolean endOfBatch) throws BackendException {
            CounterEvent<?> ce = (CounterEvent<?>) event;
            if (ce.key == null) return;
            if (ce.delta == 0L) return;
            try (Connection c = ds.getConnection();
                 PreparedStatement ps = c.prepareStatement(upsertSql)) {
                bindKey(ps, 1, ce.key);
                ps.setLong(2, ce.delta);
                WriteGuard.verify();
                ps.executeUpdate();
            } catch (SQLException e) {
                throw new BackendException("counter write failed", e);
            }
        }
    }

    private final class LegacyCounterWriteHandler<E> implements StorageEventHandler<E> {
        private final String table;

        LegacyCounterWriteHandler(String table) {
            this.table = table;
        }

        @Override
        public void onEvent(E event, long sequence, boolean endOfBatch) throws BackendException {
            CounterEvent<?> ce = (CounterEvent<?>) event;
            if (ce.key == null) return;
            if (ce.delta == 0L) return;
            try (Connection c = ds.getConnection()) {
                try (SqlTransaction tx = new SqlTransaction(c)) {
                    legacyInsertCounter(c, table, ce.key, 0L);
                    legacyAddCounter(c, table, ce.key, ce.delta);
                    tx.commit();
                }
            } catch (SQLException e) {
                throw new BackendException("counter write failed", e);
            }
        }
    }

    private interface CounterStrategy {
        static @NotNull CounterStrategy of(@NotNull SqlDialect dialect, @NotNull CounterSql sql) {
            if (dialect.usesLegacySqliteUpsert()) return LegacyCounterStrategy.INSTANCE;
            if (dialect.supportsReturning()) return new ReturningCounterStrategy(sql);
            return new SelectCounterStrategy(sql);
        }

        <E> @NotNull StorageEventHandler<E> writeHandler(@NotNull SqlCounterAdapter adapter, @NotNull String table);

        long incrementBy(@NotNull SqlCounterAdapter adapter, @NotNull String table,
                         @NotNull Object key, long delta) throws SQLException;

        long setIfHigher(@NotNull SqlCounterAdapter adapter, @NotNull String table,
                         @NotNull Object key, long value) throws SQLException;
    }

    private record LegacyCounterStrategy() implements CounterStrategy {
        private static final @NotNull CounterStrategy INSTANCE = new LegacyCounterStrategy();

        @Override
        public <E> @NotNull StorageEventHandler<E> writeHandler(@NotNull SqlCounterAdapter adapter, @NotNull String table) {
            return adapter.new LegacyCounterWriteHandler<>(table);
        }

        @Override
        public long incrementBy(@NotNull SqlCounterAdapter adapter, @NotNull String table,
                                @NotNull Object key, long delta) throws SQLException {
            return adapter.legacyIncrementBy(table, key, delta);
        }

        @Override
        public long setIfHigher(@NotNull SqlCounterAdapter adapter, @NotNull String table,
                                @NotNull Object key, long value) throws SQLException {
            return adapter.legacySetIfHigher(table, key, value);
        }
    }

    private record ReturningCounterStrategy(@NotNull CounterSql sql) implements CounterStrategy {
        @Override
        public <E> @NotNull StorageEventHandler<E> writeHandler(@NotNull SqlCounterAdapter adapter, @NotNull String table) {
            return adapter.new CounterWriteHandler<>(sql.increment(table));
        }

        @Override
        public long incrementBy(@NotNull SqlCounterAdapter adapter, @NotNull String table,
                                @NotNull Object key, long delta) throws SQLException {
            return adapter.incrementReturning(sql.increment(table), key, delta);
        }

        @Override
        public long setIfHigher(@NotNull SqlCounterAdapter adapter, @NotNull String table,
                                @NotNull Object key, long value) throws SQLException {
            return adapter.setIfHigherReturning(sql.setIfHigher(table), key, value);
        }
    }

    private record SelectCounterStrategy(@NotNull CounterSql sql) implements CounterStrategy {
        @Override
        public <E> @NotNull StorageEventHandler<E> writeHandler(@NotNull SqlCounterAdapter adapter, @NotNull String table) {
            return adapter.new CounterWriteHandler<>(sql.increment(table));
        }

        @Override
        public long incrementBy(@NotNull SqlCounterAdapter adapter, @NotNull String table,
                                @NotNull Object key, long delta) throws SQLException {
            return adapter.incrementSelect(table, sql.increment(table), key, delta);
        }

        @Override
        public long setIfHigher(@NotNull SqlCounterAdapter adapter, @NotNull String table,
                                @NotNull Object key, long value) throws SQLException {
            return adapter.setIfHigherSelect(table, sql.setIfHigher(table), key, value);
        }
    }

    private interface CounterSql {
        static @NotNull CounterSql of(@NotNull SqlDialect dialect) {
            if ("mysql".equals(dialect.name())) return new MysqlCounterSql(dialect);
            return new ConflictCounterSql(dialect);
        }

        @NotNull String increment(@NotNull String table);

        @NotNull String setIfHigher(@NotNull String table);
    }

    private record MysqlCounterSql(@NotNull SqlDialect dialect) implements CounterSql {
        @Override
        public @NotNull String increment(@NotNull String table) {
            String id = dialect.quoteIdentifier("id");
            String value = dialect.quoteIdentifier("value");
            return "INSERT INTO " + table + " (" + id + ", " + value + ") VALUES (?, ?) "
                + "ON DUPLICATE KEY UPDATE " + value + " = " + value + " + " + dialect.excludedRef(value);
        }

        @Override
        public @NotNull String setIfHigher(@NotNull String table) {
            String id = dialect.quoteIdentifier("id");
            String value = dialect.quoteIdentifier("value");
            return "INSERT INTO " + table + " (" + id + ", " + value + ") VALUES (?, ?) "
                + "ON DUPLICATE KEY UPDATE " + value + " = " + dialect.greatestFn(value, dialect.excludedRef(value));
        }
    }

    private record ConflictCounterSql(@NotNull SqlDialect dialect) implements CounterSql {
        @Override
        public @NotNull String increment(@NotNull String table) {
            String id = dialect.quoteIdentifier("id");
            String value = dialect.quoteIdentifier("value");
            return "INSERT INTO " + table + " (" + id + ", " + value + ") VALUES (?, ?) "
                + "ON CONFLICT (" + id + ") DO UPDATE SET " + value + " = "
                + table + "." + value + " + " + dialect.excludedRef(value);
        }

        @Override
        public @NotNull String setIfHigher(@NotNull String table) {
            String id = dialect.quoteIdentifier("id");
            String value = dialect.quoteIdentifier("value");
            return "INSERT INTO " + table + " (" + id + ", " + value + ") VALUES (?, ?) "
                + "ON CONFLICT (" + id + ") DO UPDATE SET " + value + " = "
                + dialect.greatestFn(table + "." + value, dialect.excludedRef(value));
        }
    }

    // ============================== execute dispatch ==============================

    private long get(@NotNull StoreId id, @NotNull CounterOps.GetOp<?> op) throws SQLException {
        String table = dialect.quoteIdentifier(id.physicalName());
        try (Connection c = ds.getConnection();
             PreparedStatement ps = c.prepareStatement("SELECT value FROM " + table + " WHERE id = ?")) {
            bindKey(ps, 1, op.key());
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getLong("value") : 0L;
            }
        }
    }

    private <K> Map<K, Long> getMany(@NotNull StoreId id, Class<?> keyType, @NotNull CounterOps.GetManyOp<K> op) throws SQLException {
        Collection<K> keys = op.keys();
        if (keys.isEmpty()) return Map.of();
        Map<K, Long> out = new LinkedHashMap<>(keys.size() * 4 / 3 + 1);
        // JDBC returns fresh arrays. Associate by contents, then return the caller's original keys.
        Map<ByteBuffer, Long> binaryValues = keyType == byte[].class ? new LinkedHashMap<>() : null;
        for (K k : keys) out.put(k, 0L);

        String table = dialect.quoteIdentifier(id.physicalName());
        String placeholders = String.join(", ", keys.stream().map(k -> "?").toList());
        String sql = "SELECT id, value FROM " + table + " WHERE id IN (" + placeholders + ")";
        try (Connection c = ds.getConnection();
             PreparedStatement ps = c.prepareStatement(sql)) {
            int idx = 1;
            for (K k : keys) bindKey(ps, idx++, k);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    @SuppressWarnings("unchecked")
                    K key = (K) extractKey(rs, "id", keyType);
                    if (binaryValues != null) binaryValues.put(ByteBuffer.wrap((byte[]) key), rs.getLong("value"));
                    else if (key != null) out.put(key, rs.getLong("value"));
                }
            }
        }
        if (binaryValues != null) {
            out.replaceAll((key, absent) -> binaryValues.getOrDefault(ByteBuffer.wrap((byte[]) key), absent));
        }
        return out;
    }

    private long incrementBy(@NotNull StoreId id, @NotNull CounterOps.IncrementByOp<?> op) throws SQLException {
        String table = dialect.quoteIdentifier(id.physicalName());
        return counterStrategy.incrementBy(this, table, op.key(), op.delta());
    }

    private long setIfHigher(@NotNull StoreId id, @NotNull CounterOps.SetIfHigherOp<?> op) throws SQLException {
        String table = dialect.quoteIdentifier(id.physicalName());
        return counterStrategy.setIfHigher(this, table, op.key(), op.value());
    }

    private long incrementReturning(@NotNull String upsert, @NotNull Object key, long delta) throws SQLException {
        String sql = upsert + " RETURNING value";
        try (Connection c = ds.getConnection();
             PreparedStatement ps = c.prepareStatement(sql)) {
            bindKey(ps, 1, key);
            ps.setLong(2, delta);
            WriteGuard.verify();
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getLong("value") : delta;
            }
        }
    }

    private long incrementSelect(@NotNull String table, @NotNull String upsert,
                                 @NotNull Object key, long delta) throws SQLException {
        return upsertThenSelect(table, upsert, key, delta);
    }

    private long setIfHigherReturning(@NotNull String upsert, @NotNull Object key, long value) throws SQLException {
        String sql = upsert + " RETURNING value";
        try (Connection c = ds.getConnection();
             PreparedStatement ps = c.prepareStatement(sql)) {
            bindKey(ps, 1, key);
            ps.setLong(2, value);
            WriteGuard.verify();
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getLong("value") : value;
            }
        }
    }

    private long setIfHigherSelect(@NotNull String table, @NotNull String upsert,
                                   @NotNull Object key, long value) throws SQLException {
        return upsertThenSelect(table, upsert, key, value);
    }

    private long upsertThenSelect(@NotNull String table, @NotNull String upsert,
                                  @NotNull Object key, long fallback) throws SQLException {
        try (Connection c = ds.getConnection()) {
            try (SqlTransaction tx = new SqlTransaction(c)) {
                try (PreparedStatement ps = c.prepareStatement(upsert)) {
                    bindKey(ps, 1, key);
                    ps.setLong(2, fallback);
                    WriteGuard.verify();
                    ps.executeUpdate();
                }
                try (PreparedStatement sel = c.prepareStatement(
                        "SELECT value FROM " + table + " WHERE id = ?")) {
                    bindKey(sel, 1, key);
                    try (ResultSet rs = sel.executeQuery()) {
                        long value = rs.next() ? rs.getLong("value") : fallback;
                        tx.commit();
                        return value;
                    }
                }
            }
        }
    }

    private long legacyIncrementBy(@NotNull String table, @NotNull Object key, long delta) throws SQLException {
        try (Connection c = ds.getConnection()) {
            try (SqlTransaction tx = new SqlTransaction(c)) {
                legacyInsertCounter(c, table, key, 0L);
                legacyAddCounter(c, table, key, delta);
                long value = selectCounterValue(c, table, key, delta);
                tx.commit();
                return value;
            }
        }
    }

    private long legacySetIfHigher(@NotNull String table, @NotNull Object key, long value) throws SQLException {
        try (Connection c = ds.getConnection()) {
            try (SqlTransaction tx = new SqlTransaction(c)) {
                legacyInsertCounter(c, table, key, value);
                legacyMaxCounter(c, table, key, value);
                long current = selectCounterValue(c, table, key, value);
                tx.commit();
                return current;
            }
        }
    }

    private void legacyInsertCounter(
            @NotNull Connection c,
            @NotNull String table,
            @NotNull Object key,
            long value) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("INSERT OR IGNORE INTO " + table
                + " (" + dialect.quoteIdentifier("id") + ", " + dialect.quoteIdentifier("value") + ") VALUES (?, ?)")) {
            bindKey(ps, 1, key);
            ps.setLong(2, value);
            WriteGuard.verify();
            ps.executeUpdate();
        }
    }

    private void legacyAddCounter(
            @NotNull Connection c,
            @NotNull String table,
            @NotNull Object key,
            long delta) throws SQLException {
        String value = dialect.quoteIdentifier("value");
        try (PreparedStatement ps = c.prepareStatement("UPDATE " + table
                + " SET " + value + " = " + value + " + ? WHERE " + dialect.quoteIdentifier("id") + " = ?")) {
            ps.setLong(1, delta);
            bindKey(ps, 2, key);
            WriteGuard.verify();
            ps.executeUpdate();
        }
    }

    private void legacyMaxCounter(
            @NotNull Connection c,
            @NotNull String table,
            @NotNull Object key,
            long incoming) throws SQLException {
        String value = dialect.quoteIdentifier("value");
        try (PreparedStatement ps = c.prepareStatement("UPDATE " + table
                + " SET " + value + " = MAX(" + value + ", ?) WHERE " + dialect.quoteIdentifier("id") + " = ?")) {
            ps.setLong(1, incoming);
            bindKey(ps, 2, key);
            WriteGuard.verify();
            ps.executeUpdate();
        }
    }

    private long selectCounterValue(
            @NotNull Connection c,
            @NotNull String table,
            @NotNull Object key,
            long fallback) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("SELECT value FROM " + table
                + " WHERE " + dialect.quoteIdentifier("id") + " = ?")) {
            bindKey(ps, 1, key);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getLong("value") : fallback;
            }
        }
    }

    // ============================== key bind/extract ==============================

    private void bindKey(@NotNull PreparedStatement ps, int idx,
                                @NotNull Object key) throws SQLException {
        if (key instanceof UUID u) {
            if ("postgres".equals(dialect.name())) ps.setObject(idx, u);
            else ps.setBytes(idx, UuidCodec.toBytes(u));
            return;
        }
        if (key instanceof String s) { ps.setString(idx, s); return; }
        if (key instanceof Long l) { ps.setLong(idx, l); return; }
        if (key instanceof Integer i) { ps.setInt(idx, i); return; }
        if (key instanceof byte[] b) {
            if ("mysql".equals(dialect.name()) && b.length > MYSQL_BINARY_KEY_LIMIT) {
                throw new SQLException("MySQL binary counter keys cannot exceed " + MYSQL_BINARY_KEY_LIMIT + " bytes");
            }
            ps.setBytes(idx, b);
            return;
        }
        if (key instanceof Enum<?> e) { ps.setInt(idx, e.ordinal()); return; }
        throw new SQLException("unsupported counter key type: " + key.getClass().getName());
    }

    private @Nullable Object extractKey(@NotNull ResultSet rs, @NotNull String col,
                                               @NotNull Class<?> keyType) throws SQLException {
        if (keyType == UUID.class) {
            if ("postgres".equals(dialect.name())) return rs.getObject(col, UUID.class);
            byte[] raw = rs.getBytes(col);
            if (raw.length == 16) return UuidCodec.fromBytes(raw);
            // SQLite accepted text UUIDs from the earlier JDBC setObject binding.
            return UUID.fromString(rs.getString(col));
        }
        if (keyType.isEnum()) {
            int ordinal = rs.getInt(col);
            Object[] constants = keyType.getEnumConstants();
            if (ordinal < 0 || ordinal >= constants.length) throw new SQLException("Invalid counter enum key " + ordinal);
            return constants[ordinal];
        }
        if (keyType == String.class) return rs.getString(col);
        if (keyType == Long.class || keyType == long.class) { long v = rs.getLong(col); return rs.wasNull() ? null : v; }
        if (keyType == Integer.class || keyType == int.class) { int v = rs.getInt(col); return rs.wasNull() ? null : v; }
        if (keyType == byte[].class) return rs.getBytes(col);
        return rs.getObject(col);
    }

    private @NotNull String keyColumnType(@NotNull Class<?> keyType) {
        if (keyType == UUID.class) return dialect.name().equals("postgres") ? "UUID" : "BINARY(16)";
        if (keyType == String.class) return "VARCHAR(255)";
        if (keyType == Long.class || keyType == long.class) return "BIGINT";
        if (keyType == Integer.class || keyType == int.class) return "INTEGER";
        if (keyType == byte[].class) return switch (dialect.name()) {
            case "postgres" -> "BYTEA";
            case "mysql" -> "VARBINARY(" + MYSQL_BINARY_KEY_LIMIT + ")";
            default -> "BLOB";
        };
        if (keyType.isEnum()) return "INTEGER";
        throw new IllegalArgumentException("unsupported counter key type: " + keyType.getName());
    }
}
