package ac.grim.grimac.internal.storage.backend.redis.v2;

import ac.grim.grimac.api.storage.category.BuiltinStores;
import ac.grim.grimac.api.storage.model.VerboseFormat;
import ac.grim.grimac.api.storage.registry.StoreId;
import ac.grim.grimac.internal.storage.util.UuidV7;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.params.ScanParams;
import redis.clients.jedis.resps.ScanResult;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Base64;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;

/**
 * Moves one watched V1 hash at a time. An interrupted scan can be repeated without
 * overwriting a live row. Index backfill uses the returned key immediately.
 */
final class RedisLegacyRows {
    private RedisLegacyRows() {}

    static boolean entityIndex(StoreId store, String suffix) {
        return suffix.startsWith("__idx:")
                || (store.equals(BuiltinStores.SESSIONS_ID) && suffix.startsWith("by-player:"))
                || (store.equals(BuiltinStores.PLAYER_IDENTITIES_ID) && suffix.startsWith("by-name-lower:"));
    }

    static String convert(Jedis j, StoreId store, String prefix, String key) {
        String suffix = key.substring(prefix.length());
        boolean checks = store.equals(BuiltinStores.CHECK_CATALOG_ID);
        boolean violations = store.equals(BuiltinStores.VIOLATIONS_ID);
        boolean sessions = store.equals(BuiltinStores.SESSIONS_ID);
        boolean players = store.equals(BuiltinStores.PLAYER_IDENTITIES_ID);
        if (checks) {
            // V1 uses a SET of ids, a by-stable STRING lookup and a HASH per numeric id.
            if (suffix.equals("ids") || suffix.startsWith("by-stable:")) {
                if (!"hash".equals(j.type(key))) return null;
            }
            if (!numeric(suffix)) return key;
        } else if (!(violations || sessions || players)
                || (suffix.length() != 32 && !(violations && suffix.length() <= 19 && numeric(suffix)))) {
            return key;
        }
        j.watch(key);
        try {
            Map<String, String> row = j.hgetAll(key);
            if (row.isEmpty()) return null;
            String targetId;
            byte[] binaryVerbose = null;
            if (checks) {
                targetId = row.get("stable_key");
                if (suffix.equals(targetId)) return key;
                if (targetId == null || !suffix.equals(row.get("check_id"))) {
                    throw new IllegalStateException("Ambiguous legacy check row " + key);
                }
            } else {
                String field = violations ? "id" : sessions ? "session_id" : "uuid";
                if (!suffix.equals(row.get(field))) throw new IllegalStateException("Mismatched legacy id " + key);
                targetId = suffix.length() == 32 ? uuid(suffix)
                        : UuidV7.fromTimestampMs(Long.parseLong(row.get("occurred_at")), Long.parseLong(suffix)).toString();
                row.put(field, targetId);
                for (String column : new String[]{"player_uuid", "session_id", "instance_id", "startup_id"}) {
                    row.computeIfPresent(column, (name, value) -> uuid(value));
                }
                if (sessions) row.putIfAbsent("closed_at", "0");
                if (violations) {
                    row.putIfAbsent("verbose_format", "0");
                    if (row.containsKey("verbose") && Integer.parseInt(row.get("verbose_format"))
                            == VerboseFormat.STRUCTURED_V1.code()) {
                        binaryVerbose = Base64.getDecoder().decode(row.remove("verbose"));
                    }
                }
            }
            String target = prefix + targetId;
            j.watch(target);
            if (j.exists(target)) {
                if (!j.exists(key)) return target;
                throw new IllegalStateException("Cannot overwrite existing Redis row " + target);
            }
            // Remove only the legacy lookup still pointing at the row being moved.
            String lookup = null;
            if (checks) {
                lookup = prefix + "by-stable:" + Base64.getUrlEncoder().withoutPadding().encodeToString(bytes(targetId));
            } else if (players && row.containsKey("current_name")) {
                lookup = prefix + "by-name-lower:" + row.get("current_name").toLowerCase(Locale.ROOT);
            }
            if (lookup != null) {
                j.watch(lookup);
                if (!suffix.equals(j.get(lookup))) lookup = null;
            }
            Map<byte[], byte[]> encoded = new LinkedHashMap<>();
            row.forEach((name, value) -> encoded.put(bytes(name), bytes(value)));
            if (binaryVerbose != null) encoded.put(bytes("verbose"), binaryVerbose);
            try (var tx = j.multi()) {
                tx.hset(bytes(target), encoded);
                tx.del(key);
                if (lookup != null) tx.del(lookup);
                if (checks) tx.srem(prefix + "ids", suffix);
                if (violations || sessions) tx.zrem(prefix + "by-player:" + row.get("player_uuid").replace("-", ""), suffix);
                if (violations) tx.zrem(prefix + "by-session:" + row.get("session_id").replace("-", ""), suffix);
                if (RedisKeys.commit(tx)) return target;
            }
            if (!j.exists(key)) return target;
            throw new IllegalStateException("Legacy Redis row changed during upgrade " + key);
        } finally {
            j.unwatch();
        }
    }

    /** V1 used one hash per setting. V2 stores a binary field in a hash per scope. */
    static void settings(Jedis j, String prefix) {
        ScanParams params = new ScanParams().match(RedisKeys.escapeGlob(prefix) + "*:*:*").count(1000);
        String cursor = ScanParams.SCAN_POINTER_START;
        do {
            ScanResult<String> scan = j.scan(cursor, params);
            cursor = scan.getCursor();
            for (String key : scan.getResult()) {
                j.watch(key);
                try {
                    Map<String, String> row = j.hgetAll(key);
                    if (!row.containsKey("value_b64") || !row.containsKey("scope")
                            || !row.containsKey("scope_key") || !row.containsKey("key")) continue;
                    String target = prefix + row.get("scope") + ":" + row.get("scope_key");
                    if (!key.equals(target + ":" + row.get("key"))) continue;
                    byte[] field = bytes(row.get("key"));
                    byte[] value = Base64.getDecoder().decode(row.get("value_b64"));
                    j.watch(target);
                    byte[] existing = j.hget(bytes(target), field);
                    if (existing != null && !Arrays.equals(existing, value)) {
                        throw new IllegalStateException("Conflicting legacy Redis setting " + key);
                    }
                    try (var tx = j.multi()) {
                        tx.hset(bytes(target), field, value);
                        tx.del(key);
                        if (!RedisKeys.commit(tx) && j.exists(key)) {
                            throw new IllegalStateException("Redis setting changed during upgrade " + key);
                        }
                    }
                } finally {
                    j.unwatch();
                }
            }
        } while (!ScanParams.SCAN_POINTER_START.equals(cursor));
    }

    private static boolean numeric(String value) {
        return !value.isEmpty() && value.chars().allMatch(Character::isDigit);
    }

    private static String uuid(String value) {
        if (value.length() != 32) return UUID.fromString(value).toString();
        return new UUID(HexFormat.fromHexDigitsToLong(value, 0, 16),
                HexFormat.fromHexDigitsToLong(value, 16, 32)).toString();
    }

    private static byte[] bytes(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }
}
