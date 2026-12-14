package ac.grim.grimac.internal.storage.backend.redis.v2;

import ac.grim.grimac.api.storage.backend.BackendException;
import ac.grim.grimac.api.storage.backend.KindAdapter;
import ac.grim.grimac.api.storage.backend.StorageEventHandler;
import ac.grim.grimac.api.storage.category.BuiltinStores;
import ac.grim.grimac.api.storage.category.Capability;
import ac.grim.grimac.api.storage.category.Category;
import ac.grim.grimac.api.storage.kind.KeyValueEvent;
import ac.grim.grimac.api.storage.kind.KeyValueScoped;
import ac.grim.grimac.api.storage.kind.Operation;
import ac.grim.grimac.api.storage.kind.ops.KeyValueScopedOps;
import ac.grim.grimac.api.storage.model.SettingScope;
import ac.grim.grimac.api.storage.registry.Migration;
import ac.grim.grimac.api.storage.registry.StoreId;
import ac.grim.grimac.internal.storage.core.WriteGuard;
import org.jetbrains.annotations.ApiStatus;
import org.jetbrains.annotations.NotNull;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;

import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.EnumSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.logging.Logger;

/**
 * Redis adapter for {@link KeyValueScoped} stores. One Redis HASH per
 * {@code (scope, scopeKey)} tenant — hash fields are the setting keys,
 * hash values are the raw setting bytes. Simple pairs retain their original
 * {@code <prefix><storeId>:<scope>:<scopeKey>} keys. Unsafe pairs use a
 * colon-free versioned suffix that cannot match a legacy hash.
 *
 * <p>Uses the binary Jedis {@code hset/hget/hgetAll/hdel} overloads
 * ({@code byte[]} signatures) so values round-trip arbitrary bytes
 * losslessly — the String overload would corrupt non-UTF-8 payloads.
 * Hash keys and field names are UTF-8.
 */
@ApiStatus.Internal
public final class RedisKVScopedAdapter implements KindAdapter<KeyValueScoped<?, ?>> {

    private final @NotNull JedisPool pool;
    private final @NotNull String keyPrefix;
    private final @NotNull Logger logger;

    public RedisKVScopedAdapter(@NotNull JedisPool pool, @NotNull String keyPrefix,
                                @NotNull Logger logger) {
        this.pool = pool;
        this.keyPrefix = keyPrefix;
        this.logger = logger;
    }

    @SuppressWarnings("unchecked")
    @Override public @NotNull Class<KeyValueScoped<?, ?>> kindType() {
        return (Class<KeyValueScoped<?, ?>>) (Class<?>) KeyValueScoped.class;
    }

    @Override public @NotNull EnumSet<Capability> subcapabilities() {
        return EnumSet.of(Capability.KIND_KV_SCOPED, Capability.ATOMIC_UPSERT);
    }

    @Override
    public void ensureStore(@NotNull StoreId id, @NotNull KeyValueScoped<?, ?> kind) throws BackendException {
        if (!BuiltinStores.SETTINGS_ID.equals(id)) return;
        try (var j = pool.getResource()) {
            RedisLegacyRows.settings(j, keyPrefix + id.physicalName() + ":");
        } catch (RuntimeException e) {
            throw new BackendException("redis legacy settings upgrade failed", e);
        }
    }

    @Override
    public void dropStore(@NotNull StoreId id, @NotNull KeyValueScoped<?, ?> kind) throws BackendException {
        try {
            RedisKeys.deleteByPrefix(pool, keyPrefix + id.physicalName() + ":");
        } catch (RuntimeException e) {
            throw new BackendException("redis kv dropStore failed for " + id.physicalName(), e);
        }
    }

    @Override
    public <E> @NotNull StorageEventHandler<E> writeHandler(
            @NotNull StoreId id, @NotNull KeyValueScoped<?, ?> kind, @NotNull Category<E> category) {
        String storePrefix = keyPrefix + id.physicalName() + ":";
        return (event, sequence, endOfBatch) -> {
            KeyValueEvent<?, ?> kve = (KeyValueEvent<?, ?>) event;
            if (kve.scope == null || kve.scopeKey == null || kve.key == null) return;
            KeyValueScoped.validateKey(kve.key);
            if (!kve.remove && kve.value == null) return;
            writeField(hash(storePrefix, kve.scope, kve.scopeKey), bytes(kve.key),
                    kve.remove ? null : valueAsBytes(kve.value));
        };
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    @Override
    public <R> R execute(@NotNull StoreId id, @NotNull KeyValueScoped<?, ?> kind,
                         @NotNull Operation<R> op) throws BackendException {
        String storePrefix = keyPrefix + id.physicalName() + ":";
        if (op instanceof KeyValueScopedOps.GetOp<?, ?> g) KeyValueScoped.validateKey(g.key());
        if (op instanceof KeyValueScopedOps.PutOp<?, ?> p) KeyValueScoped.validateKey(p.key());
        if (op instanceof KeyValueScopedOps.RemoveOp<?> r) KeyValueScoped.validateKey(r.key());
        if (op instanceof KeyValueScopedOps.PutAllOp<?, ?> p) {
            if (p.values().isEmpty()) return null;
            p.values().keySet().forEach(KeyValueScoped::validateKey);
        }
        try {
            if (op instanceof KeyValueScopedOps.GetOp<?, ?> g)       return (R) get(storePrefix, kind, g);
            if (op instanceof KeyValueScopedOps.GetAllOp<?, ?> g)    return (R) getAll(storePrefix, kind, g);
            if (op instanceof KeyValueScopedOps.PutOp<?, ?> p)       { put(storePrefix, p); return null; }
            if (op instanceof KeyValueScopedOps.PutAllOp<?, ?> p)    { putAll(storePrefix, p); return null; }
            if (op instanceof KeyValueScopedOps.RemoveOp<?> r)       { remove(storePrefix, r); return null; }
            if (op instanceof KeyValueScopedOps.RemoveAllOp<?> r)    { removeAll(storePrefix, r); return null; }
            if (op instanceof KeyValueScopedOps.CountOp<?> c)        return (R) Long.valueOf(count(storePrefix, c));
            throw new UnsupportedOperationException("RedisKVScopedAdapter: " + op.getClass().getName());
        } catch (RuntimeException e) {
            throw new BackendException("redis kv failed", e);
        }
    }

    @Override public @NotNull List<Migration<KeyValueScoped<?, ?>>> migrations(@NotNull KeyValueScoped<?, ?> kind) { return List.of(); }

    private record ScopedHash(byte[] key, String[] ambiguous) {
        byte[] resolve(Jedis j) throws BackendException {
            if (ambiguous != null && j.exists(ambiguous) != 0L) {
                throw new BackendException("Ambiguous legacy Redis scope. Verify the original scope and scope key "
                        + "before moving the old hash into the kv3 namespace.");
            }
            return key;
        }
    }

    private static ScopedHash hash(String prefix, Object scope, String scopeKey) {
        String name = scope.toString();
        String original = prefix + name + ":" + scopeKey;
        // Built-in enum scopes never contained a colon or percent escape.
        if (scope instanceof SettingScope) return new ScopedHash(bytes(original), null);
        boolean extraSeparator = name.indexOf(':') >= 0 || scopeKey.indexOf(':') >= 0;
        if (!extraSeparator && name.indexOf('%') < 0) return new ScopedHash(bytes(original), null);

        // A legacy hash can represent multiple pairs, either through a colon
        // in either component or a literal percent escape in the first one.
        // Never try both keys as read fallbacks or silently claim one on write.
        String escaped = prefix + name.replace("%", "%25").replace(":", "%3A") + ":" + scopeKey;
        if (!extraSeparator && !name.contains("%25") && !name.contains("%3A")) {
            return new ScopedHash(bytes(original), new String[]{escaped});
        }
        Base64.Encoder encoder = Base64.getUrlEncoder().withoutPadding();
        String versioned = prefix + "kv3|" + encoder.encodeToString(bytes(name))
                + "|" + encoder.encodeToString(bytes(scopeKey));
        return new ScopedHash(bytes(versioned), new String[]{original, escaped});
    }

    private Optional<Object> get(String prefix, KeyValueScoped<?, ?> kind, KeyValueScopedOps.GetOp<?, ?> op) throws BackendException {
        ScopedHash hash = hash(prefix, op.scope(), op.scopeKey());
        try (var j = pool.getResource()) {
            byte[] v = j.hget(hash.resolve(j), bytes(op.key()));
            return v == null ? Optional.empty() : Optional.of(decodeValue(kind, v));
        }
    }

    private Map<String, Object> getAll(String prefix, KeyValueScoped<?, ?> kind, KeyValueScopedOps.GetAllOp<?, ?> op) throws BackendException {
        ScopedHash hash = hash(prefix, op.scope(), op.scopeKey());
        try (var j = pool.getResource()) {
            Map<byte[], byte[]> all = j.hgetAll(hash.resolve(j));
            Map<String, Object> out = new LinkedHashMap<>(all.size());
            all.forEach((k, v) -> {
                if (v != null) out.put(new String(k, StandardCharsets.UTF_8), decodeValue(kind, v));
            });
            return out;
        }
    }

    private static @NotNull Object decodeValue(@NotNull KeyValueScoped<?, ?> kind, byte @NotNull [] raw) {
        if (kind.valueType() == String.class) {
            return new String(raw, StandardCharsets.UTF_8);
        }
        return raw;
    }

    private void writeField(ScopedHash hash, byte[] field, byte[] value) throws BackendException {
        try (var j = pool.getResource()) {
            byte[] key = hash.resolve(j);
            WriteGuard.verify();
            if (value == null) j.hdel(key, field);
            else j.hset(key, field, value);
        }
    }

    private void put(String prefix, KeyValueScopedOps.PutOp<?, ?> op) throws BackendException {
        writeField(hash(prefix, op.scope(), op.scopeKey()), bytes(op.key()), valueAsBytes(op.value()));
    }

    private void putAll(String prefix, KeyValueScopedOps.PutAllOp<?, ?> op) throws BackendException {
        ScopedHash hash = hash(prefix, op.scope(), op.scopeKey());
        Map<byte[], byte[]> fields = new LinkedHashMap<>(op.values().size());
        for (Map.Entry<String, ?> e : op.values().entrySet()) {
            fields.put(bytes(KeyValueScoped.validateKey(e.getKey())), valueAsBytes(e.getValue()));
        }
        if (fields.isEmpty()) return;
        try (var j = pool.getResource()) {
            byte[] key = hash.resolve(j);
            WriteGuard.verify();
            j.hset(key, fields);
        }
    }

    private void remove(String prefix, KeyValueScopedOps.RemoveOp<?> op) throws BackendException {
        writeField(hash(prefix, op.scope(), op.scopeKey()), bytes(op.key()), null);
    }

    private void removeAll(String prefix, KeyValueScopedOps.RemoveAllOp<?> op) throws BackendException {
        ScopedHash hash = hash(prefix, op.scope(), op.scopeKey());
        try (var j = pool.getResource()) {
            byte[] key = hash.resolve(j);
            WriteGuard.verify();
            j.del(key);
        }
    }

    private long count(String prefix, KeyValueScopedOps.CountOp<?> op) throws BackendException {
        ScopedHash hash = hash(prefix, op.scope(), op.scopeKey());
        try (var j = pool.getResource()) {
            return j.hlen(hash.resolve(j));
        }
    }

    private static byte @NotNull [] bytes(@NotNull String s) {
        return s.getBytes(java.nio.charset.StandardCharsets.UTF_8);
    }

    /**
     * Coerce a KV value into bytes — same contract as the SQL adapter.
     * byte[] passes through; String is encoded as UTF-8 so callers that
     * still pass legacy String values keep working. Other types fail
     * loud rather than silently round-tripping through {@code toString}.
     */
    private static byte @NotNull [] valueAsBytes(@NotNull Object value) throws BackendException {
        if (value instanceof byte[] b) return b;
        if (value instanceof String s) return bytes(s);
        throw new BackendException("KV value must be byte[] or String, got " + value.getClass().getName());
    }
}
