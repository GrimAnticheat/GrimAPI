package ac.grim.grimac.internal.storage.backend.redis.v2;

import ac.grim.grimac.api.storage.backend.Backend;
import ac.grim.grimac.api.storage.backend.BackendException;
import ac.grim.grimac.api.storage.check.CheckCatalogRepairResult;
import ac.grim.grimac.api.storage.check.CheckCatalogRow;
import ac.grim.grimac.internal.storage.checks.JdbcCheckCatalogRepair;
import ac.grim.grimac.internal.storage.core.WriteGuard;
import org.jetbrains.annotations.ApiStatus;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.params.ScanParams;
import redis.clients.jedis.resps.ScanResult;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

@ApiStatus.Internal
public final class RedisCheckCatalogRepair {
    private RedisCheckCatalogRepair() {}

    // Lua scripts cannot roll back after a Redis command error. Check every
    // index type and the score before the first write. Also heal the state
    // left by a previous interrupted repair whose hash already has the new ID.
    private static final String REPAIR_CHECK = """
        local current = redis.call('HGET', KEYS[1], 'check_id')
        if not current or current ~= ARGV[1] then return 0 end
        local score = redis.call('HGET', KEYS[1], 'occurred_at')
        if not tonumber(score) then return redis.error_reply('Invalid violation timestamp') end
        for i = 2,#KEYS do redis.call('ZSCORE', KEYS[i], ARGV[3]) end
        redis.call('ZADD', KEYS[2], score, ARGV[3])
        for i = 3,#KEYS do redis.call('ZREM', KEYS[i], ARGV[3]) end
        if current == ARGV[2] then return 0 end
        redis.call('HSET', KEYS[1], 'check_id', ARGV[2])
        return 1
        """;

    private static final String REPAIR_VERSION = """
        if redis.call('HGET', KEYS[1], 'introduced_version') ~= ARGV[1] then return 0 end
        redis.call('HSET', KEYS[1], 'introduced_version', ARGV[2])
        return 1
        """;

    private static JedisPool pool(Backend backend) throws BackendException {
        return backend.unwrap(JedisPool.class)
                .orElseThrow(() -> new BackendException("Redis unavailable for check-catalog repair"));
    }

    private static String prefix(Backend backend) {
        return backend instanceof RedisBackend redis ? redis.keyPrefix() : "grim:";
    }

    public static @NotNull List<CheckCatalogRow> load(Backend backend, String checksStore) throws BackendException {
        try (Jedis j = pool(backend).getResource()) {
            return loadRedisCatalogRows(j, prefix(backend) + checksStore + ":", null);
        } catch (RuntimeException e) {
            throw new BackendException("Redis check-catalog load failed on " + backend.id(), e);
        }
    }

    public static @NotNull CheckCatalogRepairResult run(
            @NotNull Backend backend,
            @NotNull String checksStore,
            @NotNull String violationsStore,
            @NotNull Map<Integer, Integer> legacyToCatalogCheckIds,
            @Nullable String introducedVersionReplacement, Runnable verifyWrite) throws BackendException {
        String keyPrefix = prefix(backend);
        try (Jedis j = pool(backend).getResource()) {
            long violationsUpdated = 0L;
            if (!legacyToCatalogCheckIds.isEmpty()) {
                String violPrefix = keyPrefix + violationsStore + ":";
                String byCheckPrefix = violPrefix + "by-check_id:";
                Map<Integer, List<String>> oldIndexes = new HashMap<>();
                legacyToCatalogCheckIds.forEach((legacy, target) -> {
                    if (!legacy.equals(target)) {
                        oldIndexes.computeIfAbsent(target, ignored -> new ArrayList<>()).add(byCheckPrefix + legacy);
                    }
                });
                ScanParams violParams = new ScanParams().match(RedisKeys.escapeGlob(violPrefix) + "*").count(500);
                String cursor = ScanParams.SCAN_POINTER_START;
                do {
                    verifyWrite.run();
                    ScanResult<String> res = j.scan(cursor, violParams);
                    cursor = res.getCursor();
                    for (String key : res.getResult()) {
                        // Direct violation hashes are <violPrefix><eventId> with no further ':';
                        // partition and internal ZSETs (by-*, __idx:*, __*) must not be probed with HGET.
                        if (key.indexOf(':', violPrefix.length()) >= 0
                                || key.startsWith(violPrefix + "__")) continue;
                        String raw = j.hget(key, "check_id");
                        if (raw == null) continue;
                        int legacyId;
                        try {
                            legacyId = Integer.parseInt(raw);
                        } catch (NumberFormatException ignored) {
                            continue;
                        }
                        int catalogId = legacyToCatalogCheckIds.getOrDefault(legacyId, legacyId);
                        List<String> old = oldIndexes.get(catalogId);
                        if (old == null) continue;
                        List<String> keys = new ArrayList<>(old.size() + 2);
                        keys.add(key);
                        keys.add(byCheckPrefix + catalogId);
                        keys.addAll(old);
                        String eventId = key.substring(violPrefix.length());
                        verifyWrite.run();
                        WriteGuard.verify();
                        violationsUpdated += (Long) j.eval(REPAIR_CHECK, keys,
                                List.of(raw, Integer.toString(catalogId), eventId));
                    }
                } while (!ScanParams.SCAN_POINTER_START.equals(cursor));
            }

            long versionsUpdated = 0L;
            if (introducedVersionReplacement != null && !introducedVersionReplacement.isBlank()) {
                List<String> checkRowKeys = new ArrayList<>();
                loadRedisCatalogRows(j, keyPrefix + checksStore + ":", checkRowKeys);
                for (String key : checkRowKeys) {
                    verifyWrite.run();
                    WriteGuard.verify();
                    versionsUpdated += (Long) j.eval(REPAIR_VERSION, List.of(key),
                            List.of(JdbcCheckCatalogRepair.STUB_VERSION, introducedVersionReplacement));
                }
            }
            return new CheckCatalogRepairResult(legacyToCatalogCheckIds.size(), violationsUpdated, versionsUpdated);
        } catch (IllegalStateException lostOwnership) {
            throw lostOwnership;
        } catch (RuntimeException e) {
            throw new BackendException("Redis check-catalog repair failed", e);
        }
    }

    private static @NotNull List<CheckCatalogRow> loadRedisCatalogRows(
            @NotNull Jedis j,
            @NotNull String checksPrefix,
            @Nullable List<String> rowKeysOut) {
        List<CheckCatalogRow> rows = new ArrayList<>();
        ScanParams params = new ScanParams().match(RedisKeys.escapeGlob(checksPrefix) + "*").count(500);
        String cursor = ScanParams.SCAN_POINTER_START;
        do {
            ScanResult<String> res = j.scan(cursor, params);
            cursor = res.getCursor();
            for (String key : res.getResult()) {
                if (key.startsWith(checksPrefix + "__idx:")) continue;
                if ((key.startsWith(checksPrefix + "by-stable:") || key.equals(checksPrefix + "ids"))
                        && !"hash".equals(j.type(key))) continue;
                Map<String, String> h = j.hgetAll(key);
                String rawId = h.get("check_id");
                String stableKey = h.get("stable_key");
                if (rawId == null || stableKey == null) continue;
                int id;
                try {
                    id = Integer.parseInt(rawId);
                } catch (NumberFormatException ignored) {
                    continue;
                }
                long introducedAt = 0L;
                String rawAt = h.get("introduced_at");
                if (rawAt != null) {
                    try { introducedAt = Long.parseLong(rawAt); } catch (NumberFormatException ignored) {}
                }
                rows.add(new CheckCatalogRow(id, stableKey, h.get("display"), h.get("description"),
                        h.get("introduced_version"), introducedAt));
                if (rowKeysOut != null) rowKeysOut.add(key);
            }
        } while (!ScanParams.SCAN_POINTER_START.equals(cursor));
        return rows;
    }
}
