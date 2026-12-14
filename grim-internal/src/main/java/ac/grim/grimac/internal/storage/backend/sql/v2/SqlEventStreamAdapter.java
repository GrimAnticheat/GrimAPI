package ac.grim.grimac.internal.storage.backend.sql.v2;

import ac.grim.grimac.internal.storage.core.WriteGuard;
import ac.grim.grimac.api.storage.backend.BackendException;
import ac.grim.grimac.api.storage.backend.KindAdapter;
import ac.grim.grimac.api.storage.backend.StorageEventHandler;
import ac.grim.grimac.internal.storage.core.BufferedWriteHandler;
import ac.grim.grimac.api.storage.category.Capability;
import ac.grim.grimac.api.storage.category.Category;
import ac.grim.grimac.api.storage.codec.EncodeShape;
import ac.grim.grimac.internal.storage.codec.bson.BsonCodec;
import ac.grim.grimac.internal.storage.codec.bson.BsonCodecs;
import ac.grim.grimac.api.storage.kind.EventStream;
import ac.grim.grimac.api.storage.kind.Operation;
import ac.grim.grimac.api.storage.kind.ops.EventStreamOps;
import ac.grim.grimac.api.storage.query.Cursor;
import ac.grim.grimac.api.storage.query.Cursors;
import ac.grim.grimac.api.storage.query.Page;
import ac.grim.grimac.api.storage.registry.Migration;
import ac.grim.grimac.api.storage.registry.StoreId;
import ac.grim.grimac.internal.storage.backend.sql.v2.dialect.SqlDialect;
import ac.grim.grimac.internal.storage.retention.DeleteOlderThanOp;
import ac.grim.grimac.internal.storage.util.UuidCodec;
import ac.grim.grimac.internal.storage.util.UuidV7;
import org.jetbrains.annotations.ApiStatus;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Collection;
import java.util.EnumSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.logging.Logger;

/**
 * SQL adapter for {@link EventStream} stores (e.g. violations). Uses a
 * regular table (not timeseries — SQL doesn't have native timeseries)
 * with per-field columns matching the record's {@link EncodeShape}.
 * Retention is handled via explicit {@code DELETE WHERE timestamp < ?}
 * (no TTL monitor).
 *
 * <p>Table columns are derived from the record's EncodeShape fields at
 * ensureStore time, mirroring SqlEntityAdapter's DDL pattern. Partition
 * fields become indexed columns for efficient filtered reads.
 */
@ApiStatus.Internal
public final class SqlEventStreamAdapter implements KindAdapter<EventStream<?, ?>> {

    private final int batchFlushCap;

    private final @NotNull DataSource ds;
    private final @NotNull SqlDialect dialect;
    private final boolean nativeUuid;
    private final @NotNull Logger logger;

    public SqlEventStreamAdapter(@NotNull DataSource ds, @NotNull SqlDialect dialect,
                                 @NotNull Logger logger) {
        this(ds, dialect, logger, ac.grim.grimac.api.storage.config.WritePathConfig.defaults().batchSize());
    }

    public SqlEventStreamAdapter(@NotNull DataSource ds, @NotNull SqlDialect dialect,
                                 @NotNull Logger logger, int batchFlushCap) {
        if (batchFlushCap <= 0) throw new IllegalArgumentException("batchFlushCap");
        this.batchFlushCap = batchFlushCap;
        this.ds = ds;
        this.dialect = dialect;
        this.nativeUuid = "postgres".equals(dialect.name());
        this.logger = logger;
    }

    @SuppressWarnings("unchecked")
    @Override public @NotNull Class<EventStream<?, ?>> kindType() {
        return (Class<EventStream<?, ?>>) (Class<?>) EventStream.class;
    }

    @Override public @NotNull EnumSet<Capability> subcapabilities() {
        return EnumSet.of(Capability.KIND_EVENT_STREAM, Capability.EVENT_STREAM_RANGE_BY_TIME);
    }

    @Override
    public void ensureStore(@NotNull StoreId id, @NotNull EventStream<?, ?> kind) throws BackendException {
        EncodeShape shape = kind.codec().shape();
        try (Connection c = ds.getConnection(); Statement s = c.createStatement()) {
            SchemaConnections.waitForever(c);
            WriteGuard.verify();
            s.executeUpdate(createTableDdl(id.physicalName(), shape));
            SqlColumns.upgrade(s, dialect, id.physicalName(), shape, logger);
            maybeRebuildForUuidId(c, id.physicalName(), kind, shape);
            // An operator's composite index whose leading column is the partition (or timestamp)
            // column serves the same reads, so the single-column default is only created without one.
            CoveringIndexes existing = CoveringIndexes.read(c, dialect, id.physicalName(), logger);
            for (String partition : kind.partitionFields()) {
                String idxName = StoreId.boundedIdentifier("idx_" + id.physicalName() + "_" + partition, 63);
                existing.ensure(s, idxName, List.of(partition), false,
                    dialect.createPlainIndexSql(id.physicalName(), idxName, List.of(partition)));
            }
            String tsIdx = StoreId.boundedIdentifier("idx_" + id.physicalName() + "_ts", 63);
            existing.ensure(s, tsIdx, List.of(kind.timestampField()), false,
                dialect.createPlainIndexSql(id.physicalName(), tsIdx, List.of(kind.timestampField())));
        } catch (SQLException e) {
            throw new BackendException("failed to ensure event stream table " + id, e);
        }
    }

    @Override
    public void dropStore(@NotNull StoreId id, @NotNull EventStream<?, ?> kind) throws BackendException {
        try (Connection c = ds.getConnection(); Statement s = c.createStatement()) {
            WriteGuard.verify();
            s.executeUpdate("DROP TABLE IF EXISTS " + dialect.quoteIdentifier(id.physicalName()));
        } catch (SQLException e) {
            throw new BackendException("failed to drop event stream table " + id, e);
        }
    }

    @Override
    public <E> @NotNull StorageEventHandler<E> writeHandler(
            @NotNull StoreId id, @NotNull EventStream<?, ?> kind, @NotNull Category<E> category) {
        EncodeShape shape = kind.codec().shape();
        String table = dialect.quoteIdentifier(id.physicalName());
        StringBuilder cols = new StringBuilder();
        StringBuilder placeholders = new StringBuilder();
        for (int i = 0; i < shape.fields().size(); i++) {
            if (i > 0) { cols.append(", "); placeholders.append(", "); }
            cols.append(dialect.quoteIdentifier(shape.fields().get(i).name()));
            placeholders.append('?');
        }
        String insertSql = "INSERT INTO " + table + " (" + cols + ") VALUES (" + placeholders + ")";
        return new EventStreamWriteHandler<>(insertSql, kind, shape);
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    @Override
    public <R> R execute(@NotNull StoreId id, @NotNull EventStream<?, ?> kind,
                         @NotNull Operation<R> op) throws BackendException {
        try {
            if (op instanceof EventStreamOps.PageOp<?> p)           return (R) page(id, kind, p);
            if (op instanceof EventStreamOps.RangeByTimeOp<?> r)    return (R) rangeByTime(id, kind, r);
            if (op instanceof EventStreamOps.CountOp c)             return (R) Long.valueOf(count(id, kind, c));
            if (op instanceof EventStreamOps.CountManyOp<?> c)      return (R) countMany(id, kind, c);
            if (op instanceof EventStreamOps.CountDistinctOp c)     return (R) Long.valueOf(countDistinct(id, kind, c));
            if (op instanceof EventStreamOps.DeleteByPartitionOp d) { deleteByPartition(id, kind, d); return null; }
            if (op instanceof EventStreamOps.DeleteOlderThanOp d)   { deleteOlderThan(id, kind, d); return null; }
            if (op instanceof DeleteOlderThanOp d)
                return (R) Long.valueOf(SqlRetention.deleteOlderThan(ds, dialect, id.physicalName(), kind.codec().shape().idField(), d));
            throw new UnsupportedOperationException(
                "SqlEventStreamAdapter does not handle " + op.getClass().getName());
        } catch (SQLException e) {
            throw new BackendException("sql event stream execute failed for " + op.getClass().getSimpleName(), e);
        }
    }

    @Override
    public @NotNull List<Migration<EventStream<?, ?>>> migrations(@NotNull EventStream<?, ?> kind) {
        return List.of();
    }

    // ============================== writeHandler ==============================

    @SuppressWarnings({"unchecked", "rawtypes"})
    private final class EventStreamWriteHandler<E> extends BufferedWriteHandler<E, Object> {
        private final String insertSql;
        private final EventStream kind;
        private final EncodeShape shape;
        private final BsonCodec codec;

        EventStreamWriteHandler(String insertSql, EventStream<?, ?> kind, EncodeShape shape) {
            super(batchFlushCap);
            this.insertSql = insertSql;
            this.kind = kind;
            this.shape = shape;
            this.codec = BsonCodecs.regular(kind.recordType());
        }

        @Override
        protected Object encode(E event) {
            return kind.eventToRecord().apply(event);
        }

        @Override
        protected void writeBatch(List<Object> pendingRecords) throws SQLException {
            try (Connection c = ds.getConnection()) {
                try (SqlTransaction tx = new SqlTransaction(c);
                     PreparedStatement ps = c.prepareStatement(insertSql)) {
                    for (Object record : pendingRecords) {
                        bindRecord(ps, record);
                        ps.addBatch();
                    }
                    WriteGuard.verify();
                    ps.executeBatch();
                    verifyLease();
                    tx.commit();
                }
            }
        }

        private void bindRecord(@NotNull PreparedStatement ps, @NotNull Object record) throws SQLException {
            int idx = 1;
            for (int i = 0; i < shape.fields().size(); i++) {
                SqlBindings.bind(ps, idx++, shape.fields().get(i), codec.readField(record, i), nativeUuid);
            }
        }
    }

    // ============================== execute dispatch ==============================

    @SuppressWarnings("unchecked")
    private <R> Page<R> page(@NotNull StoreId id, @NotNull EventStream<?, ?> kind,
                             @NotNull EventStreamOps.PageOp<R> op) throws SQLException {
        EncodeShape shape = kind.codec().shape();
        String table = dialect.quoteIdentifier(id.physicalName());
        String tsCol = dialect.quoteIdentifier(kind.timestampField());
        String idCol = dialect.quoteIdentifier(shape.idField());
        String partCol = dialect.quoteIdentifier(op.partition());
        EncodeShape.FieldDef partField = fieldDef(shape, op.partition());
        EncodeShape.FieldDef idField = fieldDef(shape, shape.idField());

        boolean hasCursor = op.cursor() != null;
        String sql;
        if (hasCursor) {
            // Keyset pagination: seek past the (timestamp, id) of the
            // last row in the previous page.
            sql = "SELECT * FROM " + table
                + " WHERE " + partCol + " = ?"
                + " AND (" + tsCol + " > ? OR (" + tsCol + " = ? AND " + idCol + " > ?))"
                + " ORDER BY " + tsCol + " ASC, " + idCol + " ASC"
                + " LIMIT ?";
        } else {
            sql = "SELECT * FROM " + table
                + " WHERE " + partCol + " = ?"
                + " ORDER BY " + tsCol + " ASC, " + idCol + " ASC"
                + " LIMIT ?";
        }
        try (Connection c = ds.getConnection();
             PreparedStatement ps = c.prepareStatement(sql)) {
            int idx = 1;
            SqlBindings.bind(ps, idx++, partField, op.key(), nativeUuid);
            if (hasCursor) {
                Cursors.Decoded d = Cursors.decode(op.cursor());
                Object idValue = SqlBindings.bytesToId(idField, d.idBytes());
                ps.setLong(idx++, d.orderedKey()); // ts >
                ps.setLong(idx++, d.orderedKey()); // ts =
                SqlBindings.bind(ps, idx++, idField, idValue, nativeUuid); // id >
            }
            ps.setInt(idx, op.pageSize() + 1);
            return readPageWithCursor(ps, kind, op.pageSize());
        }
    }

    @SuppressWarnings("unchecked")
    private <R> Page<R> rangeByTime(@NotNull StoreId id, @NotNull EventStream<?, ?> kind,
                                    @NotNull EventStreamOps.RangeByTimeOp<R> op) throws SQLException {
        EncodeShape shape = kind.codec().shape();
        String table = dialect.quoteIdentifier(id.physicalName());
        String tsCol = dialect.quoteIdentifier(kind.timestampField());
        String idCol = dialect.quoteIdentifier(shape.idField());
        EncodeShape.FieldDef idField = fieldDef(shape, shape.idField());

        boolean hasCursor = op.cursor() != null;
        // Exclusive upper bound (< toEpochMs) to match Mongo semantics.
        // When a cursor is present, also seek past the (timestamp, id) of
        // the previous page's last row.
        String sql = hasCursor
            ? "SELECT * FROM " + table
                + " WHERE " + tsCol + " >= ? AND " + tsCol + " < ?"
                + " AND (" + tsCol + " > ? OR (" + tsCol + " = ? AND " + idCol + " > ?))"
                + " ORDER BY " + tsCol + " ASC, " + idCol + " ASC"
                + " LIMIT ?"
            : "SELECT * FROM " + table
                + " WHERE " + tsCol + " >= ? AND " + tsCol + " < ?"
                + " ORDER BY " + tsCol + " ASC, " + idCol + " ASC"
                + " LIMIT ?";
        try (Connection c = ds.getConnection();
             PreparedStatement ps = c.prepareStatement(sql)) {
            int idx = 1;
            ps.setLong(idx++, op.fromEpochMs());
            ps.setLong(idx++, op.toEpochMs());
            if (hasCursor) {
                Cursors.Decoded d = Cursors.decode(op.cursor());
                Object idValue = SqlBindings.bytesToId(idField, d.idBytes());
                ps.setLong(idx++, d.orderedKey()); // ts >
                ps.setLong(idx++, d.orderedKey()); // ts =
                SqlBindings.bind(ps, idx++, idField, idValue, nativeUuid); // id >
            }
            ps.setInt(idx, op.pageSize() + 1);
            return readPageWithCursor(ps, kind, op.pageSize());
        }
    }

    private long count(@NotNull StoreId id, @NotNull EventStream<?, ?> kind,
                       @NotNull EventStreamOps.CountOp op) throws SQLException {
        String table = dialect.quoteIdentifier(id.physicalName());
        String sql = "SELECT COUNT(*) FROM " + table
            + " WHERE " + dialect.quoteIdentifier(op.partition()) + " = ?";
        EncodeShape shape = kind.codec().shape();
        try (Connection c = ds.getConnection();
             PreparedStatement ps = c.prepareStatement(sql)) {
            SqlBindings.bind(ps, 1, fieldDef(shape, op.partition()), op.key(), nativeUuid);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getLong(1) : 0L;
            }
        }
    }

    @SuppressWarnings("unchecked")
    private <K> Map<K, Long> countMany(@NotNull StoreId id, @NotNull EventStream<?, ?> kind,
                                       @NotNull EventStreamOps.CountManyOp<K> op) throws SQLException {
        Collection<K> keys = op.keys();
        if (keys.isEmpty()) return Map.of();
        EncodeShape shape = kind.codec().shape();
        String table = dialect.quoteIdentifier(id.physicalName());
        String partCol = dialect.quoteIdentifier(op.partition());
        String placeholders = String.join(", ", keys.stream().map(k -> "?").toList());
        String sql = "SELECT " + partCol + ", COUNT(*) AS cnt FROM " + table
            + " WHERE " + partCol + " IN (" + placeholders + ")"
            + " GROUP BY " + partCol;
        Map<K, Long> out = new LinkedHashMap<>(keys.size() * 4 / 3 + 1);
        for (K k : keys) out.put(k, 0L);
        EncodeShape.FieldDef partField = fieldDef(shape, op.partition());
        try (Connection c = ds.getConnection();
             PreparedStatement ps = c.prepareStatement(sql)) {
            int idx = 1;
            for (K k : keys) SqlBindings.bind(ps, idx++, partField, k, nativeUuid);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    @SuppressWarnings("unchecked")
                    K key = (K) SqlBindings.extract(rs, partField);
                    if (key != null) out.put(key, rs.getLong("cnt"));
                }
            }
        }
        return out;
    }

    private long countDistinct(@NotNull StoreId id, @NotNull EventStream<?, ?> kind,
                               @NotNull EventStreamOps.CountDistinctOp op) throws SQLException {
        String table = dialect.quoteIdentifier(id.physicalName());
        String sql = "SELECT COUNT(DISTINCT " + dialect.quoteIdentifier(op.field()) + ") FROM " + table
            + " WHERE " + dialect.quoteIdentifier(op.partition()) + " = ?";
        EncodeShape shape = kind.codec().shape();
        try (Connection c = ds.getConnection();
             PreparedStatement ps = c.prepareStatement(sql)) {
            SqlBindings.bind(ps, 1, fieldDef(shape, op.partition()), op.key(), nativeUuid);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getLong(1) : 0L;
            }
        }
    }

    private void deleteByPartition(@NotNull StoreId id, @NotNull EventStream<?, ?> kind,
                                   @NotNull EventStreamOps.DeleteByPartitionOp op) throws SQLException {
        String table = dialect.quoteIdentifier(id.physicalName());
        EncodeShape shape = kind.codec().shape();
        try (Connection c = ds.getConnection();
             PreparedStatement ps = c.prepareStatement(
                 "DELETE FROM " + table + " WHERE " + dialect.quoteIdentifier(op.partition()) + " = ?")) {
            SqlBindings.bind(ps, 1, fieldDef(shape, op.partition()), op.key(), nativeUuid);
            WriteGuard.verify();
            ps.executeUpdate();
        }
    }

    private void deleteOlderThan(@NotNull StoreId id, @NotNull EventStream<?, ?> kind,
                                 @NotNull EventStreamOps.DeleteOlderThanOp op) throws SQLException {
        String table = dialect.quoteIdentifier(id.physicalName());
        String tsField = dialect.quoteIdentifier(kind.timestampField());
        try (Connection c = ds.getConnection();
             PreparedStatement ps = c.prepareStatement(
                 "DELETE FROM " + table + " WHERE " + tsField + " < ?")) {
            ps.setLong(1, op.cutoffEpochMs());
            WriteGuard.verify();
            ps.executeUpdate();
        }
    }

    // ============================== helpers ==============================

    @SuppressWarnings({"unchecked", "rawtypes"})
    private <R> Page<R> readPageWithCursor(@NotNull PreparedStatement ps,
                                           @NotNull EventStream<?, ?> kind,
                                           int pageSize) throws SQLException {
        BsonCodec codec = BsonCodecs.regular(kind.recordType());
        EncodeShape shape = kind.codec().shape();
        String tsFieldName = kind.timestampField();
        String idFieldName = shape.idField();
        EncodeShape.FieldDef idField = fieldDef(shape, idFieldName);
        List<R> items = new ArrayList<>(pageSize);
        Cursor nextCursor = null;
        long lastTs = 0;
        Object lastIdValue = null;
        try (ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                if (items.size() >= pageSize) {
                    // Overflow row: encode (lastTs, lastIdBytes) of the
                    // final page row as the next-page cursor. Portable
                    // shape — Mongo/SQL/Redis share decode via
                    // Cursors.decode.
                    nextCursor = lastIdValue == null
                        ? null
                        : Cursors.encode(lastTs, SqlBindings.idToBytes(idField, lastIdValue));
                    break;
                }
                Object[] args = new Object[shape.fields().size()];
                for (int i = 0; i < shape.fields().size(); i++) {
                    EncodeShape.FieldDef f = shape.fields().get(i);
                    args[i] = SqlBindings.extract(rs, f);
                    if (f.name().equals(tsFieldName) && args[i] instanceof Number n) {
                        lastTs = n.longValue();
                    }
                    if (f.name().equals(idFieldName) && args[i] != null) {
                        lastIdValue = args[i];
                    }
                }
                items.add((R) codec.decodeFromValues(args));
            }
        }
        return new Page<>(items, nextCursor);
    }

    private @NotNull String createTableDdl(@NotNull String tableName, @NotNull EncodeShape shape) {
        StringBuilder ddl = new StringBuilder("CREATE TABLE IF NOT EXISTS ")
            .append(dialect.quoteIdentifier(tableName)).append(" (");
        boolean first = true;
        for (EncodeShape.FieldDef f : shape.fields()) {
            if (!first) ddl.append(", ");
            first = false;
            ddl.append(dialect.quoteIdentifier(f.name())).append(' ').append(dialect.columnTypeSql(f));
            if (f.name().equals(shape.idField())) ddl.append(" PRIMARY KEY");
        }
        return ddl.append(')').toString();
    }

    /**
     * Detect an EventStream table whose id column predates the UUID id
     * scheme and rebuild it in place. Shipped pre-UUIDv7 schemas declared
     * the violation id as {@code INTEGER PRIMARY KEY AUTOINCREMENT}; on
     * SQLite that column is the strict rowid alias, so once the record id
     * became a UUIDv7 every insert fails with SQLITE_MISMATCH
     * (GrimAnticheat/Grim#2768). The versioned SqliteSchema migration that
     * handled this shape (v3 → v4) only runs on the legacy phase-1 backend,
     * which the v2-only cutover no longer starts — so the v2 path must
     * detect and repair the legacy shape itself.
     */
    private void maybeRebuildForUuidId(@NotNull Connection c, @NotNull String tableName,
                                       @NotNull EventStream<?, ?> kind,
                                       @NotNull EncodeShape shape) throws SQLException {
        EncodeShape.FieldDef idField = fieldDef(shape, shape.idField());
        if (idField.javaType() != UUID.class) return;
        if (!dialect.rebuildsUuidIdColumns()) return;
        String actualType = SqlColumns.types(c, dialect, tableName).get(idField.name());
        if (actualType == null || dialect.isBinaryColumnType(actualType)) return;
        rebuildForUuidId(c, tableName, kind, shape, idField, actualType);
    }

    private void rebuildForUuidId(@NotNull Connection c, @NotNull String tableName,
                                  @NotNull EventStream<?, ?> kind, @NotNull EncodeShape shape,
                                  @NotNull EncodeShape.FieldDef idField,
                                  @NotNull String actualIdType) throws SQLException {
        String table = dialect.quoteIdentifier(tableName);
        String tmpName = tableName + "_uuid_id_rebuild";
        String tmp = dialect.quoteIdentifier(tmpName);
        logger.info(() -> "[v2-ensureStore] " + tableName + "." + idField.name() + " is "
            + actualIdType + " but the record id is a UUID; rebuilding the table with a binary id"
            + " (legacy numeric ids become deterministic UUIDv7s)");

        // Columns not in the current shape (e.g. the legacy 'metadata'
        // column) are carried over verbatim so the rebuild drops no data.
        Map<String, String> extras = SqlColumns.types(c, dialect, tableName);
        extras.keySet().removeIf(name -> fieldDefOrNull(shape, name) != null);

        StringBuilder ddl = new StringBuilder("CREATE TABLE ").append(tmp).append(" (");
        StringBuilder colList = new StringBuilder();
        StringBuilder placeholders = new StringBuilder();
        List<String> copyCols = new ArrayList<>(shape.fields().size() + extras.size());
        for (EncodeShape.FieldDef f : shape.fields()) {
            if (!copyCols.isEmpty()) { ddl.append(", "); colList.append(", "); placeholders.append(", "); }
            ddl.append(dialect.quoteIdentifier(f.name())).append(' ').append(dialect.columnTypeSql(f));
            if (f.name().equals(shape.idField())) ddl.append(" PRIMARY KEY");
            colList.append(dialect.quoteIdentifier(f.name()));
            placeholders.append('?');
            copyCols.add(f.name());
        }
        for (Map.Entry<String, String> e : extras.entrySet()) {
            ddl.append(", ").append(dialect.quoteIdentifier(e.getKey())).append(' ').append(e.getValue());
            colList.append(", ").append(dialect.quoteIdentifier(e.getKey()));
            placeholders.append(", ?");
            copyCols.add(e.getKey());
        }
        ddl.append(')');

        long copied = 0;
        try (SqlTransaction tx = new SqlTransaction(c)) {
            try (Statement s = c.createStatement()) {
                WriteGuard.verify();
                s.executeUpdate(ddl.toString());
            }
            try (PreparedStatement sel = c.prepareStatement("SELECT " + colList + " FROM " + table);
                 PreparedStatement ins = c.prepareStatement(
                     "INSERT INTO " + tmp + " (" + colList + ") VALUES (" + placeholders + ")");
                 ResultSet rs = sel.executeQuery()) {
                int batched = 0;
                while (rs.next()) {
                    UUID newId = rebuiltId(rs, kind.timestampField(), idField.name());
                    if (newId == null) {
                        throw new SQLException("Cannot convert a legacy UUID in " + tableName
                                + ". Repair the invalid id before retrying the upgrade.");
                    }
                    int idx = 1;
                    for (String col : copyCols) {
                        if (col.equals(idField.name())) {
                            ins.setBytes(idx++, UuidCodec.toBytes(newId));
                            continue;
                        }
                        EncodeShape.FieldDef f = fieldDefOrNull(shape, col);
                        ins.setObject(idx++, normalizedCopyValue(f, rs.getObject(col)));
                    }
                    ins.addBatch();
                    copied++;
                    if (++batched % batchFlushCap == 0) {
                        WriteGuard.verify();
                        ins.executeBatch();
                    }
                }
                WriteGuard.verify();
                ins.executeBatch();
            }
            try (Statement s = c.createStatement()) {
                WriteGuard.verify();
                s.executeUpdate("DROP TABLE " + table);
                WriteGuard.verify();
                s.executeUpdate("ALTER TABLE " + tmp + " RENAME TO " + table);
            }
            tx.commit();
        }
        long copiedFinal = copied;
        logger.info(() -> "[v2-ensureStore] rebuilt " + tableName + ": " + copiedFinal + " row(s) carried over");
    }

    /**
     * Mint the replacement id for one legacy row. Numeric ids become
     * deterministic UUIDv7s seeded from (timestamp, old id) so same-ms
     * rows keep their old monotonic order — identical to the phase-1
     * v3 → v4 migration. Binary and textual UUIDs pass through.
     */
    private static @Nullable UUID rebuiltId(@NotNull ResultSet rs, @NotNull String tsField,
                                            @NotNull String idColumn) throws SQLException {
        Object raw = rs.getObject(idColumn);
        if (raw instanceof Number n) return UuidV7.fromTimestampMs(rs.getLong(tsField), n.longValue());
        if (raw instanceof byte[] b && b.length == 16) return UuidCodec.fromBytes(b);
        if (raw instanceof String s) {
            try { return UUID.fromString(s); } catch (IllegalArgumentException ignored) { return null; }
        }
        return null;
    }

    /**
     * Normalize one legacy value for the rebuilt row. UUID fields stored
     * as text are re-encoded as 16-byte blobs — the query paths bind UUID
     * partition keys via {@link SqlBindings#bind} as blobs, so a raw TEXT
     * carry-over would never match and the row would vanish from partition
     * reads. Unparseable values pass through raw: the data survives even
     * if that row stays unqueryable by partition.
     */
    private static @Nullable Object normalizedCopyValue(@Nullable EncodeShape.FieldDef f,
                                                        @Nullable Object v) {
        if (f == null) return v; // extra column carried over verbatim
        if (v == null) return f.nullable() ? null : nonNullDefault(f);
        if (f.javaType() == UUID.class && v instanceof String s) {
            try {
                return UuidCodec.toBytes(UUID.fromString(s.trim()));
            } catch (IllegalArgumentException ignored) {
                return v;
            }
        }
        return v;
    }

    /**
     * Fallback for a NULL read from a legacy row into a NOT NULL column
     * of the rebuilt table (e.g. a column addMissingColumns added without
     * the constraint). Types with no safe stand-in return null and let
     * the insert surface the constraint violation.
     */
    private static @Nullable Object nonNullDefault(@NotNull EncodeShape.FieldDef f) {
        Class<?> t = f.javaType();
        if (t == long.class || t == Long.class || t == int.class || t == Integer.class
            || t == boolean.class || t == Boolean.class || t.isEnum()) return 0;
        if (t == double.class || t == Double.class || t == float.class || t == Float.class) return 0.0;
        if (t == String.class) return "";
        return null;
    }

    private static @Nullable EncodeShape.FieldDef fieldDefOrNull(@NotNull EncodeShape shape,
                                                                 @NotNull String fieldName) {
        for (EncodeShape.FieldDef f : shape.fields()) {
            if (f.name().equalsIgnoreCase(fieldName)) return f;
        }
        return null;
    }

    private static @NotNull EncodeShape.FieldDef fieldDef(@NotNull EncodeShape shape,
                                                          @NotNull String fieldName) {
        for (EncodeShape.FieldDef f : shape.fields()) {
            if (f.name().equals(fieldName)) return f;
        }
        throw new IllegalArgumentException("no field '" + fieldName + "' in shape");
    }
}
