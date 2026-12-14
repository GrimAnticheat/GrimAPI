package ac.grim.grimac.internal.storage.copy;

import ac.grim.grimac.api.storage.backend.Backend;
import ac.grim.grimac.api.storage.backend.BackendException;
import ac.grim.grimac.api.storage.backend.KindAdapter;
import ac.grim.grimac.api.storage.backend.StorageEventHandler;
import ac.grim.grimac.api.storage.category.BuiltinStores;
import ac.grim.grimac.api.storage.category.EntityCategory;
import ac.grim.grimac.api.storage.event.ViolationEvent;
import ac.grim.grimac.api.storage.kind.Entity;
import ac.grim.grimac.api.storage.kind.EventStream;
import ac.grim.grimac.api.storage.model.CheckCatalogRecord;
import ac.grim.grimac.api.storage.model.ViolationRecord;
import ac.grim.grimac.api.storage.query.Cursor;
import ac.grim.grimac.api.storage.query.Page;
import ac.grim.grimac.api.storage.registry.StoreId;
import ac.grim.grimac.internal.storage.backend.mongo.v2.MongoBackend;
import ac.grim.grimac.internal.storage.backend.redis.v2.RedisBackend;
import ac.grim.grimac.internal.storage.backend.redis.v2.RedisKeys;
import ac.grim.grimac.internal.storage.core.WriteGuard;
import ac.grim.grimac.internal.storage.util.UuidCodec;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.Projections;
import com.mongodb.client.model.Sorts;
import org.bson.BsonBinarySubType;
import org.bson.Document;
import org.bson.types.Binary;
import org.jetbrains.annotations.ApiStatus;
import org.jetbrains.annotations.NotNull;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.params.ScanParams;
import redis.clients.jedis.resps.ScanResult;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.function.LongConsumer;

/**
 * One-shot cross-backend history copier on the unified V2 {@link Backend} SPI.
 * Independently copies check catalog, verbose schemas, server startups, player
 * identities, sessions, and violations from {@code src} into {@code dst} via V2
 * {@link KindAdapter}s without touching ring buffers.
 *
 * <p>Each store is traversed independently so sessions lacking a player
 * identity row and violations lacking a matching session row are never skipped.
 */
@ApiStatus.Internal
public final class BackendToBackendCopier {

    // getMany uses one SQL parameter per ID. Stay below older SQLite's 999-parameter limit.
    private static final int MAX_ID_BATCH = 500;

    public record Result(long sessions, long violations, long players, long elapsedMs) {}

    private final Backend src;
    private final Backend dst;
    private final int pageSize;
    private final Runnable verifyWrite;

    public BackendToBackendCopier(@NotNull Backend src, @NotNull Backend dst) {
        this(src, dst, MAX_ID_BATCH);
    }

    public BackendToBackendCopier(@NotNull Backend src, @NotNull Backend dst, int pageSize) {
        this(src, dst, pageSize, () -> {});
    }

    public BackendToBackendCopier(@NotNull Backend src, @NotNull Backend dst, @NotNull Runnable verifyWrite) {
        this(src, dst, MAX_ID_BATCH, verifyWrite);
    }

    private BackendToBackendCopier(Backend src, Backend dst, int pageSize, Runnable verifyWrite) {
        this.verifyWrite = verifyWrite;
        if (src == dst) throw new IllegalArgumentException("source and destination cannot be the same backend");
        this.src = src;
        this.dst = dst;
        if (pageSize < 1) throw new IllegalArgumentException("pageSize must be positive");
        this.pageSize = pageSize;
    }

    /** The destination history must be offline. Never merge independently allocated check IDs or append twice. */
    public Result run(LongConsumer onBatch) throws BackendException {
        return WriteGuard.call(verifyWrite, () -> copy(onBatch));
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private Result copy(LongConsumer onBatch) throws BackendException {
        if (RedisBackend.ID.equals(src.id())) {
            throw new BackendException("Redis does not support enumerating entity stores for history copy");
        }
        if (!MongoBackend.ID.equals(src.id()) && src.unwrap(DataSource.class).isEmpty()) {
            throw new BackendException("Unsupported history copy source: " + src.id());
        }
        long start = System.currentTimeMillis();
        KindAdapter<Entity<?, ?, ?>> srcEntity = (KindAdapter) src.adapterFor(BuiltinStores.SESSIONS.kind())
                .orElseThrow(() -> new BackendException("source backend lacks Entity adapter"));
        KindAdapter<EventStream<?, ?>> srcStream = (KindAdapter) src.adapterFor(BuiltinStores.VIOLATIONS.kind())
                .orElseThrow(() -> new BackendException("source backend lacks EventStream adapter"));
        KindAdapter<Entity<?, ?, ?>> dstEntity = (KindAdapter) dst.adapterFor(BuiltinStores.SESSIONS.kind())
                .orElseThrow(() -> new BackendException("destination backend lacks Entity adapter"));
        KindAdapter<EventStream<?, ?>> dstStream = (KindAdapter) dst.adapterFor(BuiltinStores.VIOLATIONS.kind())
                .orElseThrow(() -> new BackendException("destination backend lacks EventStream adapter"));

        // A catalog upsert preserves the existing ID. It cannot repair references in
        // imported violations, startup manifests or verbose schemas. Check both sides
        // before even creating destination tables, and copy the exact snapshot checked.
        Map<String, CheckCatalogRecord> catalog = new HashMap<>();
        Set<Integer> ids = new HashSet<>();
        readEntities(src, srcEntity, BuiltinStores.CHECK_CATALOG_ID, BuiltinStores.CHECK_CATALOG, row -> {
            if (catalog.put(row.stableKey(), row) != null || !ids.add(row.checkId())) {
                throw new BackendException("Source check catalog contains ambiguous check IDs");
            }
        });
        if (RedisBackend.ID.equals(dst.id())) {
            RedisDestination.check(dst, catalog);
        } else {
            if (hasRows(dst, BuiltinStores.VIOLATIONS_ID)) throw nonEmptyDestination();
            readEntities(dst, dstEntity, BuiltinStores.CHECK_CATALOG_ID, BuiltinStores.CHECK_CATALOG,
                    row -> checkMapping(catalog, row.stableKey(), row.checkId()));
        }

        verifyWrite.run();
        dstEntity.ensureStore(BuiltinStores.CHECK_CATALOG_ID, BuiltinStores.CHECK_CATALOG.kind());
        for (CheckCatalogRecord row : catalog.values()) {
            verifyWrite.run();
            dstEntity.execute(BuiltinStores.CHECK_CATALOG_ID, BuiltinStores.CHECK_CATALOG.kind(),
                    BuiltinStores.CHECK_CATALOG.upsert(row));
        }
        copyEntityStore(srcEntity, dstEntity, BuiltinStores.VERBOSE_SCHEMAS_ID, BuiltinStores.VERBOSE_SCHEMAS);
        copyEntityStore(srcEntity, dstEntity, BuiltinStores.SERVER_STARTUPS_ID, BuiltinStores.SERVER_STARTUPS);
        long copiedPlayers = copyEntityStore(
                srcEntity, dstEntity, BuiltinStores.PLAYER_IDENTITIES_ID, BuiltinStores.PLAYER_IDENTITIES);
        long copiedSessions = copyEntityStore(
                srcEntity, dstEntity, BuiltinStores.SESSIONS_ID, BuiltinStores.SESSIONS);

        verifyWrite.run();
        dstStream.ensureStore(BuiltinStores.VIOLATIONS_ID, BuiltinStores.VIOLATIONS.kind());
        long copiedViolations = copyViolations(srcStream, dstStream, onBatch);
        verifyWrite.run();
        return new Result(copiedSessions, copiedViolations, copiedPlayers, System.currentTimeMillis() - start);
    }

    private static void checkMapping(Map<String, CheckCatalogRecord> source, String stableKey, int checkId)
            throws BackendException {
        CheckCatalogRecord row = source.get(stableKey);
        if (row == null || row.checkId() != checkId) {
            throw new BackendException("Incompatible check catalog for " + stableKey
                    + " (destination ID " + checkId + "). Use a fresh destination.");
        }
    }

    private static BackendException nonEmptyDestination() {
        return new BackendException("Destination already contains violations. Copy cannot resume safely. "
                + "Verify the previous transfer or use a fresh destination.");
    }

    private <ID, R> long copyEntityStore(
            KindAdapter<Entity<?, ?, ?>> srcEntity,
            KindAdapter<Entity<?, ?, ?>> dstEntity,
            StoreId storeId,
            EntityCategory<ID, ?, R> category) throws BackendException {
        verifyWrite.run();
        dstEntity.ensureStore(storeId, category.kind());
        return readEntities(src, srcEntity, storeId, category, row -> {
            verifyWrite.run();
            dstEntity.execute(storeId, category.kind(), category.upsert(row));
        });
    }

    @FunctionalInterface
    private interface RowConsumer<R> {
        void accept(R row) throws BackendException;
    }

    private <ID, R> long readEntities(Backend backend, KindAdapter<Entity<?, ?, ?>> adapter, StoreId storeId,
                                     EntityCategory<ID, ?, R> category, RowConsumer<R> consumer) throws BackendException {
        Entity<ID, ?, R> kind = category.kind();
        String table = storeId.physicalName();
        int limit = Math.min(pageSize, MAX_ID_BATCH);
        long count = 0;
        Object after = null;
        boolean mongo = MongoBackend.ID.equals(backend.id());
        while (true) {
            verifyWrite.run();
            List<Object> keys = mongo ? MongoHistory.ids(backend, table, after, limit)
                    : sqlIds(backend, table, kind.codec().shape().idField(), after, limit);
            if (keys.isEmpty()) return count;
            List<ID> ids = new ArrayList<>(keys.size());
            for (Object key : keys) ids.add(parseId(mongo ? MongoHistory.binaryId(key) : key, kind.idType(), table));
            List<R> rows = adapter.execute(storeId, kind, category.getMany(ids));
            Set<ID> expected = new HashSet<>(ids);
            for (R row : rows) {
                if (!expected.remove(kind.idOf().apply(row))) throw new BackendException("Unexpected ID in " + table);
            }
            if (!expected.isEmpty() || rows.size() != ids.size()) {
                throw new BackendException("Missing or incompatible IDs in " + table + ". Check the schema and stop writes.");
            }
            for (R row : rows) consumer.accept(row);
            count += rows.size();
            if (keys.size() < limit) return count;
            after = keys.get(keys.size() - 1);
        }
    }

    private long copyViolations(
            KindAdapter<EventStream<?, ?>> srcStream,
            KindAdapter<EventStream<?, ?>> dstStream,
            LongConsumer onBatch) throws BackendException {
        if (!hasRows(src, BuiltinStores.VIOLATIONS_ID)) return 0L;

        StorageEventHandler<ViolationEvent> dstWriter = dstStream.writeHandler(
                BuiltinStores.VIOLATIONS_ID, BuiltinStores.VIOLATIONS.kind(), BuiltinStores.VIOLATIONS);
        ViolationEvent slot = new ViolationEvent();
        long copied = 0L;
        Cursor cursor = null;
        while (true) {
            verifyWrite.run();
            Page<ViolationRecord> page = srcStream.execute(
                    BuiltinStores.VIOLATIONS_ID,
                    BuiltinStores.VIOLATIONS.kind(),
                    BuiltinStores.VIOLATIONS.rangeByTime(Long.MIN_VALUE, Long.MAX_VALUE, cursor, pageSize));
            int lastIdx = page.items().size() - 1;
            for (int i = 0; i <= lastIdx; i++) {
                ViolationRecord v = page.items().get(i);
                slot.reset();
                slot.id(v.id())
                        .sessionId(v.sessionId())
                        .playerUuid(v.playerUuid())
                        .checkId(v.checkId())
                        .vl(v.vl())
                        .occurredEpochMs(v.occurredEpochMs())
                        .verboseData(v.verboseData())
                        .verboseFormat(v.verboseFormat());
                verifyWrite.run();
                dstWriter.onEvent(slot, copied, i == lastIdx);
                copied++;
                if (copied % pageSize == 0) onBatch.accept(copied);
            }
            cursor = page.nextCursor();
            if (cursor == null) break;
        }
        if (copied > 0 && copied % pageSize != 0) onBatch.accept(copied);
        return copied;
    }

    // Keyset paging releases the source connection before getMany or destination I/O.
    private static List<Object> sqlIds(Backend backend, String table, String column, Object after, int limit)
            throws BackendException {
        String sql = "SELECT " + column + " FROM " + table + (after == null ? "" : " WHERE " + column + " > ?")
                + " ORDER BY " + column + " LIMIT " + limit;
        try (Connection c = dataSource(backend).getConnection()) {
            if (after == null && !tableExists(c, table)) return List.of();
            try (PreparedStatement ps = c.prepareStatement(sql)) {
                if (after != null) ps.setObject(1, after);
                try (ResultSet rs = ps.executeQuery()) {
                    List<Object> ids = new ArrayList<>();
                    while (rs.next()) ids.add(rs.getObject(1));
                    return ids;
                }
            }
        } catch (SQLException e) {
            throw new BackendException("Failed to enumerate " + table + " IDs", e);
        }
    }

    private static boolean hasRows(Backend backend, StoreId store) throws BackendException {
        String table = store.physicalName();
        if (MongoBackend.ID.equals(backend.id())) return MongoHistory.hasRows(backend, table);
        try (Connection c = dataSource(backend).getConnection()) {
            if (!tableExists(c, table)) return false;
            try (Statement s = c.createStatement(); ResultSet rs = s.executeQuery("SELECT 1 FROM " + table + " LIMIT 1")) {
                return rs.next();
            }
        } catch (SQLException e) {
            throw new BackendException("Failed to inspect " + table, e);
        }
    }

    private static DataSource dataSource(Backend backend) throws BackendException {
        return backend.unwrap(DataSource.class)
                .orElseThrow(() -> new BackendException("Unsupported history copy backend: " + backend.id()));
    }

    /** Keep optional BSON and MongoDB types out of the SQL copier class. */
    private static final class MongoHistory {
        static MongoDatabase database(Backend backend) throws BackendException {
            return backend.unwrap(MongoDatabase.class)
                    .orElseThrow(() -> new BackendException("MongoDB unavailable for history copy"));
        }

        static boolean hasRows(Backend backend, String table) throws BackendException {
            return database(backend).getCollection(table).find().projection(Projections.include("_id")).first() != null;
        }

        static List<Object> ids(Backend backend, String table, Object after, int limit) throws BackendException {
            // $expr compares across BSON types. A type-bracketed $gt can silently skip legacy IDs.
            Document filter = after == null ? new Document() : new Document("$expr",
                    new Document("$gt", List.of("$_id", new Document("$literal", after))));
            return database(backend).getCollection(table).find(filter).sort(Sorts.ascending("_id"))
                    .projection(Projections.include("_id")).limit(limit).map(d -> d.get("_id")).into(new ArrayList<>());
        }

        static Object binaryId(Object value) {
            return value instanceof Binary binary && binary.getType() == BsonBinarySubType.UUID_STANDARD.getValue()
                    ? binary.getData() : value;
        }
    }

    /** Old Redis histories may have event hashes without a time index. */
    private static final class RedisDestination {
        static void check(Backend backend, Map<String, CheckCatalogRecord> source) throws BackendException {
            if (!(backend instanceof RedisBackend redis)) throw new BackendException("Unknown Redis key prefix");
            String checks = redis.keyPrefix() + BuiltinStores.CHECK_CATALOG_ID.physicalName() + ":";
            String violations = redis.keyPrefix() + BuiltinStores.VIOLATIONS_ID.physicalName() + ":";
            JedisPool pool = redis.unwrap(JedisPool.class)
                    .orElseThrow(() -> new BackendException("Redis unavailable for history copy"));
            try (Jedis jedis = pool.getResource()) {
                ScanParams params = new ScanParams().match(RedisKeys.escapeGlob(redis.keyPrefix()) + "*").count(MAX_ID_BATCH);
                String cursor = ScanParams.SCAN_POINTER_START;
                do {
                    ScanResult<String> page = jedis.scan(cursor, params);
                    cursor = page.getCursor();
                    for (String key : page.getResult()) {
                        if (key.startsWith(violations)) throw nonEmptyDestination();
                        if (!key.startsWith(checks) || key.startsWith(checks + "__idx:")) continue;
                        List<String> row = jedis.hmget(key, "stable_key", "check_id");
                        if (!key.substring(checks.length()).equals(row.get(0))) {
                            throw new BackendException("Incompatible Redis check catalog key. Use a fresh destination.");
                        }
                        checkMapping(source, row.get(0), Integer.parseInt(row.get(1)));
                    }
                } while (!ScanParams.SCAN_POINTER_START.equals(cursor));
            } catch (RuntimeException e) {
                throw new BackendException("Cannot verify Redis destination. Use a fresh destination.", e);
            }
        }
    }

    private static boolean tableExists(Connection c, String table) throws SQLException {
        try (ResultSet rs = c.getMetaData().getTables(c.getCatalog(), c.getSchema(), table, new String[]{"TABLE"})) {
            while (rs.next()) if (table.equalsIgnoreCase(rs.getString("TABLE_NAME"))) return true;
            return false;
        }
    }

    private static <ID> ID parseId(Object raw, Class<ID> idType, String table) throws BackendException {
        if (idType.isInstance(raw)) return idType.cast(raw);
        if (idType == UUID.class && raw instanceof byte[] bytes && bytes.length == 16) {
            return idType.cast(UuidCodec.fromBytes(bytes));
        }
        throw new BackendException("Malformed or legacy ID in " + table + ". Upgrade the schema before copying.");
    }

    /**
     * Wipes copied history stores on the source backend via V2 {@code dropStore}
     * + {@code ensureStore}. Callers MUST ensure the source backend is quiescent
     * (no active writers) before running {@link #run} + {@code dropSource()}, or
     * writes arriving after {@link #run} finishes will be lost.
     */
    public void dropSource() throws BackendException {
        WriteGuard.run(verifyWrite, this::dropSourceStores);
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private void dropSourceStores() throws BackendException {
        KindAdapter<EventStream<?, ?>> srcStream = (KindAdapter) src.adapterFor(BuiltinStores.VIOLATIONS.kind())
                .orElseThrow(() -> new BackendException("source backend lacks EventStream adapter"));
        KindAdapter<Entity<?, ?, ?>> srcEntity = (KindAdapter) src.adapterFor(BuiltinStores.SESSIONS.kind())
                .orElseThrow(() -> new BackendException("source backend lacks Entity adapter"));

        verifyWrite.run();
        srcStream.dropStore(BuiltinStores.VIOLATIONS_ID, BuiltinStores.VIOLATIONS.kind());
        verifyWrite.run();
        srcStream.ensureStore(BuiltinStores.VIOLATIONS_ID, BuiltinStores.VIOLATIONS.kind());
        verifyWrite.run();
        srcEntity.dropStore(BuiltinStores.SESSIONS_ID, BuiltinStores.SESSIONS.kind());
        verifyWrite.run();
        srcEntity.ensureStore(BuiltinStores.SESSIONS_ID, BuiltinStores.SESSIONS.kind());
        verifyWrite.run();
        srcEntity.dropStore(BuiltinStores.PLAYER_IDENTITIES_ID, BuiltinStores.PLAYER_IDENTITIES.kind());
        verifyWrite.run();
        srcEntity.ensureStore(BuiltinStores.PLAYER_IDENTITIES_ID, BuiltinStores.PLAYER_IDENTITIES.kind());
        verifyWrite.run();
        srcEntity.dropStore(BuiltinStores.SERVER_STARTUPS_ID, BuiltinStores.SERVER_STARTUPS.kind());
        verifyWrite.run();
        srcEntity.ensureStore(BuiltinStores.SERVER_STARTUPS_ID, BuiltinStores.SERVER_STARTUPS.kind());
        verifyWrite.run();
        srcEntity.dropStore(BuiltinStores.VERBOSE_SCHEMAS_ID, BuiltinStores.VERBOSE_SCHEMAS.kind());
        verifyWrite.run();
        srcEntity.ensureStore(BuiltinStores.VERBOSE_SCHEMAS_ID, BuiltinStores.VERBOSE_SCHEMAS.kind());
    }
}
