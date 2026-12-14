package ac.grim.grimac.internal.storage.backend.redis.v2;

import ac.grim.grimac.internal.storage.core.WriteGuard;
import org.jetbrains.annotations.ApiStatus;
import org.jetbrains.annotations.NotNull;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.Transaction;
import redis.clients.jedis.params.ScanParams;
import redis.clients.jedis.resps.ScanResult;

import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.UUID;

/**
 * Key encoding and prefix-scoped cleanup helpers for Redis v2 adapters.
 */
@ApiStatus.Internal
public final class RedisKeys {

    // Bound contention retries for a single watched row across entity and stream writes.
    static final int MAX_WATCH_ATTEMPTS = 32;

    private RedisKeys() {}

    static @NotNull String encode(@NotNull Object key) {
        if (key instanceof UUID u) return u.toString();
        if (key instanceof Enum<?> e) return String.valueOf(e.ordinal());
        if (key instanceof byte[] b) return Base64.getEncoder().encodeToString(b);
        return key.toString();
    }

    /** Deletes every Redis key strictly matching {@code storePrefix} (data and indexes). */
    static void deleteByPrefix(@NotNull JedisPool pool, @NotNull String storePrefix) {
        ScanParams params = new ScanParams().match(escapeGlob(storePrefix) + "*").count(1000);
        try (Jedis j = pool.getResource()) {
            String cursor = ScanParams.SCAN_POINTER_START;
            do {
                ScanResult<String> result = j.scan(cursor, params);
                List<String> keys = result.getResult();
                if (!keys.isEmpty()) {
                    List<String> matched = new ArrayList<>(keys.size());
                    for (String key : keys) {
                        if (key.startsWith(storePrefix)) matched.add(key);
                    }
                    if (!matched.isEmpty()) {
                        String[] batch = matched.toArray(String[]::new);
                        WriteGuard.verify();
                        j.del(batch);
                    }
                }
                cursor = result.getCursor();
            } while (!ScanParams.SCAN_POINTER_START.equals(cursor));
        }
    }

    /** EXEC returns null on WATCH conflicts and per-command errors as individual replies. */
    static boolean commit(Transaction tx) {
        WriteGuard.verify();
        List<Object> replies = tx.exec();
        if (replies == null) return false;
        for (Object reply : replies) {
            if (reply instanceof RuntimeException error) throw error;
        }
        return true;
    }

    public static @NotNull String escapeGlob(@NotNull String literal) {
        StringBuilder out = new StringBuilder(literal.length() + 4);
        for (int i = 0; i < literal.length(); i++) {
            char c = literal.charAt(i);
            if (c == '\\' || c == '*' || c == '?' || c == '[' || c == ']') out.append('\\');
            out.append(c);
        }
        return out.toString();
    }
}
