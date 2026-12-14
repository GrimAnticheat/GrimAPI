package ac.grim.grimac.internal.storage.backend.redis.v2;

import ac.grim.grimac.api.storage.backend.BackendException;
import ac.grim.grimac.api.storage.backend.KindAdapter;
import ac.grim.grimac.api.storage.backend.StorageEventHandler;
import ac.grim.grimac.api.storage.category.BuiltinStores;
import ac.grim.grimac.api.storage.category.Capability;
import ac.grim.grimac.api.storage.category.Category;
import ac.grim.grimac.api.storage.codec.EncodeShape;
import ac.grim.grimac.api.storage.kind.EventStream;
import ac.grim.grimac.api.storage.kind.Operation;
import ac.grim.grimac.api.storage.kind.ops.EventStreamOps;
import ac.grim.grimac.api.storage.query.Cursor;
import ac.grim.grimac.api.storage.query.Page;
import ac.grim.grimac.api.storage.registry.Migration;
import ac.grim.grimac.api.storage.registry.StoreId;
import ac.grim.grimac.internal.storage.codec.bson.BsonCodec;
import ac.grim.grimac.internal.storage.codec.bson.BsonCodecs;
import ac.grim.grimac.internal.storage.retention.DeleteOlderThanOp;
import ac.grim.grimac.internal.storage.core.WriteGuard;
import org.jetbrains.annotations.ApiStatus;
import org.jetbrains.annotations.NotNull;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.Pipeline;
import redis.clients.jedis.Response;
import redis.clients.jedis.params.ScanParams;
import redis.clients.jedis.resps.ScanResult;
import redis.clients.jedis.resps.Tuple;

import java.util.*;
import java.util.logging.Logger;

/**
 * Redis adapter for {@link EventStream} stores (e.g. violations).
 * Each event is a Redis HASH: {@code <prefix><storeId>:<eventId>}.
 * Partition indexes are sorted sets:
 * {@code <prefix><storeId>:by-<partition>:<partitionValue>}
 * scored by timestamp for range + pagination queries.
 */
@ApiStatus.Internal
public final class RedisEventStreamAdapter implements KindAdapter<EventStream<?, ?>> {

    private static final String TIME_INDEX = "__idx:time";

    // Keep metadata outside the stream data prefix. Copy preflight must still
    // recognize an empty destination. '#' is not a valid store name character.
    private String timeIndexMarker(StoreId id) {
        return keyPrefix + id.physicalName() + "#time-index-v1";
    }

    // One Redis command per event. Validate index types before inserting a hash,
    // and reject ID reuse just like a SQL stream primary key.
    private static final byte[] APPEND = bytes("""
        if redis.call('EXISTS', KEYS[1]) ~= 0 then return redis.error_reply('Duplicate event id') end
        for i = 2,#KEYS do redis.call('ZSCORE', KEYS[i], ARGV[1]) end
        redis.call('HSET', KEYS[1], unpack(ARGV, 3))
        for i = 2,#KEYS do redis.call('ZADD', KEYS[i], ARGV[2], ARGV[1]) end
        return 1
        """);

    private final @NotNull JedisPool pool;
    private final @NotNull String keyPrefix;
    private final @NotNull Logger logger;

    public RedisEventStreamAdapter(@NotNull JedisPool pool, @NotNull String keyPrefix,
                                   @NotNull Logger logger) {
        this.pool = pool;
        this.keyPrefix = keyPrefix;
        this.logger = logger;
    }

    @SuppressWarnings("unchecked")
    @Override public @NotNull Class<EventStream<?, ?>> kindType() {
        return (Class<EventStream<?, ?>>) (Class<?>) EventStream.class;
    }

    @Override public @NotNull EnumSet<Capability> subcapabilities() {
        return EnumSet.of(Capability.KIND_EVENT_STREAM, Capability.EVENT_STREAM_RANGE_BY_TIME);
    }

    // Backfill from live hashes, never a cached snapshot or an index that might be
    // incomplete. Checking and updating inside one script prevents a concurrent
    // repair or delete from being undone. SCAN bounds the work per invocation.
    private static final String BACKFILL = """
        for i,key in ipairs(KEYS) do
          local time = redis.call('HGET', key, ARGV[2])
          if time then
            local id = string.sub(key, string.len(ARGV[1]) + 1)
            redis.call('ZADD', ARGV[1] .. ARGV[3], time, id)
            for n=4,#ARGV do
              local value = redis.call('HGET', key, ARGV[n])
              if value then
                redis.call('ZADD', ARGV[1] .. 'by-' .. ARGV[n] .. ':' .. value, time, id)
              end
            end
          end
        end
        return #KEYS
        """;

    @Override
    public void ensureStore(@NotNull StoreId id, @NotNull EventStream<?, ?> kind) throws BackendException {
        // Only the built-in violations store predates namespaced stream keys.
        if (!BuiltinStores.VIOLATIONS_ID.equals(id)) return;
        String prefix = keyPrefix + id.physicalName() + ":";
        List<String> args = new ArrayList<>(List.of(prefix, kind.timestampField(), TIME_INDEX));
        args.addAll(kind.partitionFields());
        ScanParams params = new ScanParams().match(RedisKeys.escapeGlob(prefix) + "*").count(500);
        try (Jedis j = pool.getResource()) {
            // Complete the upgrade with old writers stopped. From then on APPEND
            // maintains every index atomically. A missing sorted set needs a scan
            // even if the marker survived a restore or eviction.
            String marker = timeIndexMarker(id);
            if ("complete".equals(j.get(marker))) {
                if (j.exists(prefix + TIME_INDEX)) return;
                // A failed rebuild must never leave a marker over a partial index.
                WriteGuard.verify();
                j.del(marker);
            }
            String cursor = ScanParams.SCAN_POINTER_START;
            do {
                ScanResult<String> scan = j.scan(cursor, params);
                cursor = scan.getCursor();
                List<String> keys = new ArrayList<>();
                for (String key : scan.getResult()) {
                    if (key.indexOf(':', prefix.length()) >= 0) continue;
                    String converted = RedisLegacyRows.convert(j, id, prefix, key);
                    if (converted != null) keys.add(converted);
                }
                if (!keys.isEmpty()) {
                    WriteGuard.verify();
                    j.eval(BACKFILL, keys, args);
                }
            } while (!ScanParams.SCAN_POINTER_START.equals(cursor));
            if (j.exists(prefix + TIME_INDEX)) {
                WriteGuard.verify();
                j.set(marker, "complete");
            }
        } catch (RuntimeException e) {
            throw new BackendException("redis violation index backfill failed", e);
        }
    }

    @Override
    public void dropStore(@NotNull StoreId id, @NotNull EventStream<?, ?> kind) throws BackendException {
        try {
            if (BuiltinStores.VIOLATIONS_ID.equals(id)) {
                String marker = timeIndexMarker(id);
                try (Jedis j = pool.getResource()) {
                    WriteGuard.verify();
                    j.del(marker);
                }
            }
            RedisKeys.deleteByPrefix(pool, keyPrefix + id.physicalName() + ":");
        } catch (RuntimeException e) {
            throw new BackendException("redis event stream dropStore failed for " + id.physicalName(), e);
        }
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    @Override
    public <E> @NotNull StorageEventHandler<E> writeHandler(
            @NotNull StoreId id, @NotNull EventStream<?, ?> kind, @NotNull Category<E> category) {
        BsonCodec codec = BsonCodecs.regular(kind.recordType());
        EncodeShape shape = kind.codec().shape();
        String storePrefix = keyPrefix + id.physicalName() + ":";
        int idIdx = idFieldIndex(shape);
        int tsIdx = tsFieldIndex(shape, kind.timestampField());
        List<String> partitions = kind.partitionFields();
        int[] partitionFields = partitions.stream().mapToInt(field -> fieldIndex(shape, field)).toArray();
        byte[][] fieldNames = shape.fields().stream().map(f -> bytes(f.name())).toArray(byte[][]::new);

        byte[] timeIndex = bytes(storePrefix + TIME_INDEX);
        return (event, sequence, endOfBatch) -> {
            Object record = ((EventStream) kind).eventToRecord().apply(event);
            String eventId = RedisKeys.encode(codec.readField(record, idIdx));
            List<byte[]> keys = new ArrayList<>(partitions.size() + 2);
            keys.add(bytes(storePrefix + eventId));
            keys.add(timeIndex);
            for (int i = 0; i < partitionFields.length; i++) {
                Object partVal = codec.readField(record, partitionFields[i]);
                if (partVal != null) {
                    keys.add(bytes(storePrefix + "by-" + partitions.get(i) + ":" + RedisKeys.encode(partVal)));
                }
            }
            List<byte[]> args = new ArrayList<>(fieldNames.length * 2 + 2);
            args.add(bytes(eventId));
            args.add(bytes(Long.toString(((Number) codec.readField(record, tsIdx)).longValue())));
            for (int i = 0; i < fieldNames.length; i++) {
                Object value = codec.readField(record, i);
                if (value != null) {
                    args.add(fieldNames[i]);
                    args.add(fieldValueBytes(shape.fields().get(i), value));
                }
            }
            try (Jedis jedis = pool.getResource()) {
                WriteGuard.verify();
                jedis.eval(APPEND, keys, args);
            } catch (RuntimeException error) {
                throw new BackendException("redis event stream write failed for " + id, error);
            }
        };
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    @Override
    public <R> R execute(@NotNull StoreId id, @NotNull EventStream<?, ?> kind,
                         @NotNull Operation<R> op) throws BackendException {
        String storePrefix = keyPrefix + id.physicalName() + ":";
        try {
            if (op instanceof EventStreamOps.CountOp c)
                return (R) Long.valueOf(count(storePrefix, c));
            if (op instanceof EventStreamOps.CountManyOp<?> c)
                return (R) countMany(storePrefix, c);
            if (op instanceof EventStreamOps.DeleteByPartitionOp d)
                { deleteByPartition(storePrefix, kind, d); return null; }
            if (op instanceof EventStreamOps.DeleteOlderThanOp d)
                { deleteOlderThan(storePrefix, kind, d.cutoffEpochMs(), 0); return null; }
            // Retention's batched delete. An event's age is its timestamp, which is what the indexes are scored by
            if (op instanceof DeleteOlderThanOp d && d.fields().equals(List.of(kind.timestampField())))
                return (R) Long.valueOf(deleteOlderThan(storePrefix, kind, d.cutoffEpochMs(), d.limit()));
            if (op instanceof EventStreamOps.CountDistinctOp c)
                return (R) Long.valueOf(countDistinct(storePrefix, c));
            if (op instanceof EventStreamOps.PageOp<?> p)
                return (R) page(storePrefix, kind, p);
            if (op instanceof EventStreamOps.RangeByTimeOp<?> r)
                return (R) rangeByTime(storePrefix, kind, r);
            throw new UnsupportedOperationException("RedisEventStreamAdapter: " + op.getClass().getName());
        } catch (RuntimeException e) {
            throw new BackendException("redis event stream failed", e);
        }
    }

    @Override public @NotNull List<Migration<EventStream<?, ?>>> migrations(@NotNull EventStream<?, ?> kind) { return List.of(); }

    private long count(String prefix, EventStreamOps.CountOp op) {
        String indexKey = prefix + "by-" + op.partition() + ":" + RedisKeys.encode(op.key());
        try (var j = pool.getResource()) {
            return j.zcard(indexKey);
        }
    }

    /** One ZCARD per key on one connection; a key without events counts 0. */
    private <K> Map<K, Long> countMany(String prefix, EventStreamOps.CountManyOp<K> op) {
        Map<K, Long> out = new LinkedHashMap<>();
        if (op.keys().isEmpty()) return out;
        try (var j = pool.getResource()) {
            for (K key : op.keys()) {
                out.put(key, j.zcard(prefix + "by-" + op.partition() + ":" + RedisKeys.encode(key)));
            }
        }
        return out;
    }

    /**
     * Distinct values of {@code field} among the events in one partition: the partition index's members, then that
     * field of each event hash, read in one pipeline. Events without the field are not counted.
     */
    private long countDistinct(String prefix, EventStreamOps.CountDistinctOp op) {
        String indexKey = prefix + "by-" + op.partition() + ":" + RedisKeys.encode(op.key());
        try (var j = pool.getResource()) {
            List<String> members = j.zrange(indexKey, 0, -1);
            if (members.isEmpty()) return 0;
            byte[] field = bytes(op.field());
            Pipeline pipeline = j.pipelined();
            List<Response<byte[]>> values = new ArrayList<>(members.size());
            for (String eventId : members) values.add(pipeline.hget(bytes(prefix + eventId), field));
            pipeline.sync();
            Set<String> distinct = new HashSet<>();
            for (Response<byte[]> value : values) {
                byte[] raw = value.get();
                if (raw != null) distinct.add(new String(raw, java.nio.charset.StandardCharsets.UTF_8));
            }
            return distinct.size();
        }
    }

    private <R> Page<R> page(String prefix, EventStream<?, ?> kind, EventStreamOps.PageOp<R> op) {
        String indexKey = prefix + "by-" + op.partition() + ":" + RedisKeys.encode(op.key());
        return pageSortedSet(prefix, indexKey, kind, Long.MIN_VALUE, Long.MAX_VALUE, false, op.cursor(), op.pageSize());
    }

    private <R> Page<R> rangeByTime(String prefix, EventStream<?, ?> kind, EventStreamOps.RangeByTimeOp<R> op) {
        if (op.fromEpochMs() >= op.toEpochMs()) return new Page<>(List.of(), null);
        return pageSortedSet(prefix, prefix + TIME_INDEX, kind, op.fromEpochMs(), op.toEpochMs(), true, op.cursor(), op.pageSize());
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private <R> Page<R> pageSortedSet(
            String prefix,
            String indexKey,
            EventStream<?, ?> kind,
            long fromEpochMs,
            long toEpochMs,
            boolean bounded,
            Cursor cursor,
            int requestedPageSize) {
        int pageSize = Math.max(1, requestedPageSize);
        BsonCodec codec = BsonCodecs.regular(kind.recordType());
        EncodeShape shape = kind.codec().shape();
        int tsIdx = tsFieldIndex(shape, kind.timestampField());

        long cursorTs = Long.MIN_VALUE;
        String cursorId = null;
        if (cursor != null) {
            String token = cursor.token();
            int sep = token.indexOf('\n');
            if (sep <= 0) throw new IllegalArgumentException("invalid cursor: " + token);
            cursorTs = Long.parseLong(token.substring(0, sep));
            cursorId = token.substring(sep + 1);
        }

        String min = cursorId != null
                ? String.valueOf(cursorTs)
                : (!bounded || fromEpochMs == Long.MIN_VALUE ? "-inf" : String.valueOf(fromEpochMs));
        String max = !bounded || toEpochMs == Long.MAX_VALUE ? "+inf" : "(" + toEpochMs;

        List<R> items = new ArrayList<>(pageSize);
        long lastTs = 0L;
        String lastId = null;
        boolean hasMore = false;
        int offset = 0;
        int chunkSize = Math.max(pageSize + 1, 64);

        try (var j = pool.getResource()) {
            while (!hasMore) {
                List<Tuple> chunk = j.zrangeByScoreWithScores(indexKey, min, max, offset, chunkSize);
                if (chunk.isEmpty()) break;
                for (Tuple t : chunk) {
                    String eventId = t.getElement();
                    Map<byte[], byte[]> hash = j.hgetAll(bytes(prefix + eventId));
                    if (hash == null || hash.isEmpty()) continue;
                    R record = (R) decodeRecord(codec, shape, hash);
                    Object tsVal = codec.readField(record, tsIdx);
                    long ts = tsVal instanceof Number n ? n.longValue() : (long) t.getScore();
                    if (bounded && (ts < fromEpochMs || ts >= toEpochMs)) continue;
                    if (cursorId != null && (ts < cursorTs || (ts == cursorTs && eventId.compareTo(cursorId) <= 0))) {
                        continue;
                    }
                    if (items.size() == pageSize) {
                        hasMore = true;
                        break;
                    }
                    items.add(record);
                    lastTs = ts;
                    lastId = eventId;
                }
                if (chunk.size() < chunkSize) break;
                offset += chunk.size();
            }
        }
        Cursor nextCursor = hasMore ? new Cursor(lastTs + "\n" + lastId) : null;
        return new Page<>(items, nextCursor);
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private static Object decodeRecord(BsonCodec codec, EncodeShape shape, Map<byte[], byte[]> hash) {
        Object[] args = new Object[shape.fields().size()];
        for (int i = 0; i < shape.fields().size(); i++) {
            byte[] raw = RedisEntityAdapter.hashGet(hash, shape.fields().get(i).name());
            args[i] = raw == null ? null : RedisEntityAdapter.parseFieldBytesStatic(shape.fields().get(i), raw);
        }
        return codec.decodeFromValues(args);
    }

    private void deleteByPartition(String prefix, EventStream<?, ?> kind, EventStreamOps.DeleteByPartitionOp op) {
        String indexKey = prefix + "by-" + op.partition() + ":" + RedisKeys.encode(op.key());
        try (Jedis jedis = pool.getResource()) {
            if (!kind.partitionFields().contains(op.partition())) {
                throw new IllegalArgumentException("Unknown partition " + op.partition());
            }
            byte[][] fields = partitionFields(kind);
            for (String id : jedis.zrange(indexKey, 0, -1)) {
                removeEvent(jedis, prefix, kind, fields, indexKey, id, null);
            }
        }
    }

    private static byte[][] partitionFields(EventStream<?, ?> kind) {
        List<String> names = new ArrayList<>(kind.partitionFields());
        names.add(kind.timestampField());
        return names.stream().map(RedisEventStreamAdapter::bytes).toArray(byte[][]::new);
    }

    /** Delete only the observed member. Never delete an index that can receive concurrent writes. */
    private static boolean removeEvent(Jedis j, String prefix, EventStream<?, ?> kind, byte[][] fields,
                                       String indexKey, String id, Long cutoff) {
        byte[] key = bytes(prefix + id);
        // A repair may have moved this event after the index read. Remove only
        // the stale member unless the watched hash still matches our selector.
        for (int attempt = 0; attempt < RedisKeys.MAX_WATCH_ATTEMPTS; attempt++) {
            j.watch(key);
            try {
                List<byte[]> values = j.hmget(key, fields);
                byte[] rawTime = values.get(fields.length - 1);
                List<String> indexes = new ArrayList<>();
                indexes.add(prefix + TIME_INDEX);
                for (int i = 0; i < fields.length - 1; i++) {
                    if (values.get(i) == null) continue;
                    String name = kind.partitionFields().get(i);
                    EncodeShape shape = kind.codec().shape();
                    Object value = RedisEntityAdapter.parseFieldBytesStatic(
                            shape.fields().get(fieldIndex(shape, name)), values.get(i));
                    indexes.add(prefix + "by-" + name + ":" + RedisKeys.encode(value));
                }
                boolean matches = rawTime != null && indexes.contains(indexKey);
                long time = rawTime == null ? 0L : Long.parseLong(new String(rawTime, java.nio.charset.StandardCharsets.UTF_8));
                boolean delete = matches && (cutoff == null || time < cutoff);
                try (var tx = j.multi()) {
                    if (delete) {
                        for (String index : indexes) tx.zrem(index, id);
                        tx.del(key);
                    } else if (matches) {
                        tx.zadd(indexKey, time, id);
                    } else {
                        tx.zrem(indexKey, id);
                    }
                    if (RedisKeys.commit(tx)) return delete;
                }
            } finally {
                j.unwatch();
            }
        }
        throw new IllegalStateException("Redis event changed repeatedly during deletion");
    }

    private long deleteOlderThan(String prefix, EventStream<?, ?> kind, long cutoffEpochMs, int limit) {
        try (Jedis j = pool.getResource()) {
            return removeOld(j, prefix, kind, partitionFields(kind), prefix + TIME_INDEX, cutoffEpochMs, limit);
        }
    }

    private static long removeOld(Jedis j, String prefix, EventStream<?, ?> kind, byte[][] fields,
                                  String indexKey, long cutoff, int limit) {
        long removed = 0;
        while (limit == 0 || removed < limit) {
            int batch = limit == 0 ? 1000 : Math.min(1000, limit - (int) removed);
            List<String> old = j.zrangeByScore(indexKey, "-inf", "(" + cutoff, 0, batch);
            if (old.isEmpty()) break;
            for (String id : old) {
                if (removeEvent(j, prefix, kind, fields, indexKey, id, cutoff)) removed++;
            }
        }
        return removed;
    }

    private static int idFieldIndex(EncodeShape shape) {
        for (int i = 0; i < shape.fields().size(); i++)
            if (shape.fields().get(i).name().equals(shape.idField())) return i;
        return 0;
    }

    private static int tsFieldIndex(EncodeShape shape, String tsField) {
        for (int i = 0; i < shape.fields().size(); i++)
            if (shape.fields().get(i).name().equals(tsField)) return i;
        return 0;
    }

    private static int fieldIndex(EncodeShape shape, String name) {
        for (int i = 0; i < shape.fields().size(); i++)
            if (shape.fields().get(i).name().equals(name)) return i;
        return 0;
    }

    private static byte[] fieldValueBytes(@NotNull EncodeShape.FieldDef f, @NotNull Object value) {
        if (f.javaType() == byte[].class) return (byte[]) value;
        return bytes(RedisKeys.encode(value));
    }

    private static byte[] bytes(@NotNull String s) {
        return s.getBytes(java.nio.charset.StandardCharsets.UTF_8);
    }
}
