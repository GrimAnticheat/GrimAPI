package ac.grim.grimac.internal.storage.backend.redis.v2;

import ac.grim.grimac.api.storage.backend.BackendException;
import ac.grim.grimac.api.storage.category.BuiltinStores;
import ac.grim.grimac.api.storage.codec.Codecs;
import ac.grim.grimac.api.storage.config.WaitStrategyType;
import ac.grim.grimac.api.storage.config.WritePathConfig;
import ac.grim.grimac.api.storage.event.ViolationEvent;
import ac.grim.grimac.api.storage.instance.ServerOwnershipGate;
import ac.grim.grimac.api.storage.kind.KeyValueScoped;
import ac.grim.grimac.api.storage.kind.ops.KeyValueScopedOps;
import ac.grim.grimac.api.storage.model.SettingScope;
import ac.grim.grimac.api.storage.model.VerboseFormat;
import ac.grim.grimac.api.storage.model.ViolationRecord;
import ac.grim.grimac.api.storage.registry.ExtensionId;
import ac.grim.grimac.api.storage.registry.StoreId;
import ac.grim.grimac.internal.storage.checks.CheckCatalogRepairRunner;
import ac.grim.grimac.internal.storage.core.DataStoreImpl;
import ac.grim.grimac.internal.storage.core.WriteGuard;
import ac.grim.grimac.internal.storage.util.UuidV7;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;

import java.nio.file.Path;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.logging.Logger;
import java.util.concurrent.atomic.AtomicInteger;

import static ac.grim.grimac.internal.storage.backend.redis.v2.RedisStoreLifecycleAndRangeTest.withRedis;
import static org.junit.jupiter.api.Assertions.*;

class RedisUpgradeTest {
    private final UUID session = UUID.randomUUID();
    private final UUID player = UUID.randomUUID();

    private static String hex(UUID id) {
        return id.toString().replace("-", "");
    }

    private ViolationEvent event(UUID id, long time) {
        return new ViolationEvent().id(id).sessionId(session).playerUuid(player)
                .checkId(7).vl(1).occurredEpochMs(time).verbose("current");
    }

    @Test
    void compactAndPreTimeIndexViolationsSurviveRestartAndRetention(@TempDir Path dir) throws Exception {
        withRedis(dir, backend -> {
            var stream = BuiltinStores.VIOLATIONS;
            var id = BuiltinStores.VIOLATIONS_ID;
            var adapter = backend.adapterFor(stream.kind()).orElseThrow();
            var writer = adapter.writeHandler(id, stream.kind(), stream);
            String prefix = backend.keyPrefix() + id.physicalName() + ":";
            UUID compact = UuidV7.next();
            UUID previous = UuidV7.next();
            UUID current = UuidV7.next();
            byte[] binary = {(byte) 0xff, 0, 3};
            try (Jedis j = backend.unwrap(JedisPool.class).orElseThrow().getResource()) {
                // V1 stored 32 hexadecimal characters per UUID and base64 binary verbose.
                j.hset(prefix + hex(compact), Map.of("id", hex(compact), "session_id", hex(session),
                        "player_uuid", hex(player), "occurred_at", "1", "vl", "1", "check_id", "7",
                        "verbose", Base64.getEncoder().encodeToString(binary), "verbose_format", "1"));
                j.zadd(prefix + "by-session:" + hex(session), 1, hex(compact));
                j.zadd(prefix + "by-player:" + hex(player), 1, hex(compact));
                // V2 before the time index had only the three by-field sorted sets.
                writer.onEvent(event(previous, 2), 0, true);
                j.del(prefix + "__idx:time");
                writer.onEvent(event(current, 3), 1, true);
            }
            adapter.ensureStore(id, stream.kind());
            adapter.ensureStore(id, stream.kind());
            try (Jedis j = backend.unwrap(JedisPool.class).orElseThrow().getResource()) {
                assertFalse(j.exists(prefix + "by-player:" + hex(player)));
                assertFalse(j.exists(prefix + "by-session:" + hex(session)));
            }
            var rows = adapter.execute(id, stream.kind(), stream.rangeByTime(0, 4, null, 10)).items();
            assertEquals(List.of(compact, previous, current), rows.stream().map(ViolationRecord::id).toList());
            assertEquals(VerboseFormat.STRUCTURED_V1, rows.get(0).verboseFormat());
            assertArrayEquals(binary, rows.get(0).verboseData());
            assertEquals(3L, adapter.execute(id, stream.kind(), stream.count("session_id", session)));
            adapter.execute(id, stream.kind(), stream.deleteOlderThan(3));
            adapter.ensureStore(id, stream.kind());
            assertEquals(1L, adapter.execute(id, stream.kind(), stream.count("check_id", 7)));
            assertEquals(current, adapter.execute(id, stream.kind(), stream.page("player_uuid", player, null, 2))
                    .items().get(0).id());
        });
    }

    @Test
    void legacySessionsPlayersCatalogAndSettingsAreUsableAfterUpgrade(@TempDir Path dir) throws Exception {
        withRedis(dir, backend -> {
            String prefix = backend.keyPrefix();
            try (Jedis j = backend.unwrap(JedisPool.class).orElseThrow().getResource()) {
                j.hset(prefix + "grim_sessions:" + hex(session), Map.of("session_id", hex(session),
                        "player_uuid", hex(player), "started_at", "10", "last_activity", "20", "client_version_pvn", "767"));
                j.zadd(prefix + "grim_sessions:by-player:" + hex(player), 10, hex(session));
                j.hset(prefix + "grim_players:" + hex(player), Map.of("uuid", hex(player),
                        "current_name", "Alex", "first_seen", "10", "last_seen", "20"));
                j.set(prefix + "grim_players:by-name-lower:alex", hex(player));
                j.hset(prefix + "grim_checks:7", Map.of("check_id", "7", "stable_key", "test", "introduced_at", "3"));
                j.sadd(prefix + "grim_checks:ids", "7");
                j.set(prefix + "grim_checks:by-stable:dGVzdA", "7");
                j.hset(prefix + "grim_settings:SERVER:g:mode", Map.of("scope", "SERVER", "scope_key", "g",
                        "key", "mode", "value_b64", "/wA=", "updated_at", "42"));
            }
            var sessions = BuiltinStores.SESSIONS;
            var players = BuiltinStores.PLAYER_IDENTITIES;
            var checks = BuiltinStores.CHECK_CATALOG;
            var settings = BuiltinStores.SETTINGS;
            var sa = backend.adapterFor(sessions.kind()).orElseThrow();
            var pa = backend.adapterFor(players.kind()).orElseThrow();
            var ca = backend.adapterFor(checks.kind()).orElseThrow();
            var kv = backend.adapterFor(settings.kind()).orElseThrow();
            for (int i = 0; i < 2; i++) {
                sa.ensureStore(BuiltinStores.SESSIONS_ID, sessions.kind());
                pa.ensureStore(BuiltinStores.PLAYER_IDENTITIES_ID, players.kind());
                ca.ensureStore(BuiltinStores.CHECK_CATALOG_ID, checks.kind());
                kv.ensureStore(BuiltinStores.SETTINGS_ID, settings.kind());
            }
            var recovered = sa.execute(BuiltinStores.SESSIONS_ID, sessions.kind(),
                    sessions.findByIndex("by_player_started", player, null, 2)).items();
            assertEquals(1, recovered.size());
            assertEquals(session, recovered.get(0).sessionId());
            assertFalse(recovered.get(0).isClosed());
            assertEquals("Alex", pa.execute(BuiltinStores.PLAYER_IDENTITIES_ID, players.kind(),
                    players.getById(player)).orElseThrow().currentName());
            assertEquals(7, ca.execute(BuiltinStores.CHECK_CATALOG_ID, checks.kind(),
                    checks.getById("test")).orElseThrow().checkId());
            assertEquals(1, CheckCatalogRepairRunner.loadCatalogRows(backend).size());
            try (Jedis j = backend.unwrap(JedisPool.class).orElseThrow().getResource()) {
                assertFalse(j.exists(prefix + "grim_players:by-name-lower:alex"));
                assertFalse(j.exists(prefix + "grim_checks:by-stable:dGVzdA"));
                assertFalse(j.exists(prefix + "grim_sessions:by-player:" + hex(player)));
                String stale = prefix + "grim_players:__idx:by_name:eq:old";
                j.zadd(stale, 0, player.toString());
                pa.execute(BuiltinStores.PLAYER_IDENTITIES_ID, players.kind(), players.deleteByIndex("by_name", "old"));
                assertEquals(0, j.zcard(stale));
                assertTrue(pa.execute(BuiltinStores.PLAYER_IDENTITIES_ID, players.kind(), players.getById(player)).isPresent());
            }
            assertArrayEquals(new byte[]{-1, 0}, kv.execute(BuiltinStores.SETTINGS_ID, settings.kind(),
                    settings.get(SettingScope.SERVER, "g", "mode")).orElseThrow());
        });
    }

    @Test
    void repairRecoversIndexFailuresAndDeleteRechecksMembership(@TempDir Path dir) throws Exception {
        withRedis(dir, backend -> {
            var stream = BuiltinStores.VIOLATIONS;
            var id = BuiltinStores.VIOLATIONS_ID;
            var adapter = backend.adapterFor(stream.kind()).orElseThrow();
            UUID eventId = UuidV7.next();
            adapter.writeHandler(id, stream.kind(), stream).onEvent(event(eventId, 42), 0, true);
            String prefix = backend.keyPrefix() + id.physicalName() + ":by-check_id:";
            try (Jedis j = backend.unwrap(JedisPool.class).orElseThrow().getResource()) {
                j.set(prefix + 8, "wrong-type");
                assertThrows(BackendException.class, () -> CheckCatalogRepairRunner.run(backend, Map.of(7, 8), null));
                assertEquals(7, adapter.execute(id, stream.kind(), stream.page("session_id", session, null, 2))
                        .items().get(0).checkId());
                assertEquals(1L, j.zcard(prefix + 7));
                j.del(prefix + 8);
                assertEquals(1L, CheckCatalogRepairRunner.run(backend, Map.of(7, 8), null).violationsUpdated());
                // Simulate the old implementation stopping after the hash change.
                j.zrem(prefix + 8, eventId.toString());
                j.zadd(prefix + 7, 42, eventId.toString());
                CheckCatalogRepairRunner.run(backend, Map.of(7, 8), null);
                assertEquals(0L, j.zcard(prefix + 7));
                assertEquals(1L, j.zcard(prefix + 8));
                j.zadd(prefix + 7, 42, eventId.toString());
                adapter.execute(id, stream.kind(), stream.deleteByPartition("check_id", 7));
                assertEquals(0L, j.zcard(prefix + 7));
                assertEquals(eventId, adapter.execute(id, stream.kind(), stream.page("check_id", 8, null, 1))
                        .items().get(0).id());
            }
        });
    }

    @Test
    void invalidBulkAndRevokedWritesDoNotChangeSettings(@TempDir Path dir) throws Exception {
        withRedis(dir, backend -> {
            var settings = BuiltinStores.SETTINGS;
            var id = BuiltinStores.SETTINGS_ID;
            var kv = backend.adapterFor(settings.kind()).orElseThrow();
            for (String invalid : List.of("", "$key", "dot.key", "nul\u0000key")) {
                assertThrows(IllegalArgumentException.class, () -> kv.execute(id, settings.kind(),
                        settings.putAll(SettingScope.SERVER, "g", Map.of("valid", new byte[]{1}, invalid, new byte[]{2}))));
            }
            AtomicInteger checks = new AtomicInteger();
            assertThrows(BackendException.class, () -> WriteGuard.run(() -> {
                if (checks.incrementAndGet() > 1) throw new IllegalStateException("lost after dispatch");
            }, () -> kv.execute(id, settings.kind(), settings.put(SettingScope.SERVER, "g", "mode", new byte[]{1}))));
            assertTrue(kv.execute(id, settings.kind(), settings.getAll(SettingScope.SERVER, "g")).isEmpty());
        });
    }

    @Test
    void scopedHashesDoNotClaimAmbiguousLegacyPairs(@TempDir Path dir) throws Exception {
        withRedis(dir, backend -> {
            var id = new StoreId("example", "labels");
            var kind = KeyValueScoped.<String, String>builder().name("labels").scope(String.class)
                    .value(String.class, Codecs.utf8String()).build();
            var kv = backend.adapterFor(kind).orElseThrow();
            String prefix = backend.keyPrefix() + id.physicalName() + ":";
            try (Jedis j = backend.unwrap(JedisPool.class).orElseThrow().getResource()) {
                j.hset(prefix + "group:c", "mode", "simple");
                j.hset(prefix + "a%3Ab:c", "mode", "legacy");
                j.hset(prefix + "a:b:d", "mode", "undetermined");
                kv.ensureStore(id, kind);
                assertEquals(Optional.of("simple"), kv.execute(id, kind,
                        new KeyValueScopedOps.GetOp<>(null, "group", "c", "mode")));
                for (String scope : List.of("a:b", "a%3Ab")) {
                    assertThrows(BackendException.class, () -> kv.execute(id, kind,
                            new KeyValueScopedOps.GetOp<>(null, scope, "c", "mode")));
                    assertThrows(BackendException.class, () -> kv.execute(id, kind,
                            new KeyValueScopedOps.RemoveAllOp<>(null, scope, "c")));
                }
                assertThrows(BackendException.class, () -> kv.execute(id, kind,
                        new KeyValueScopedOps.PutOp<>(null, "a", "b:d", "mode", "wrong")));
                assertEquals("legacy", j.hget(prefix + "a%3Ab:c", "mode"));
                assertEquals("undetermined", j.hget(prefix + "a:b:d", "mode"));
                for (String scope : List.of("a:b", "a%3Ab")) {
                    kv.execute(id, kind, new KeyValueScopedOps.PutOp<>(null, scope, "fresh", "mode", scope));
                }
                kv.execute(id, kind, new KeyValueScopedOps.RemoveAllOp<>(null, "a:b", "fresh"));
                assertEquals(Optional.of("a%3Ab"), kv.execute(id, kind,
                        new KeyValueScopedOps.GetOp<>(null, "a%3Ab", "fresh", "mode")));
                assertFalse(j.exists(prefix + "a%3Ab:fresh"));
                kv.dropStore(id, kind);
                assertTrue(j.keys(RedisKeys.escapeGlob(prefix) + "*").isEmpty());
            }
        });
    }

    @Test
    void typedAndRingMutationsRecheckOwnershipAfterScopeBinding(@TempDir Path dir) throws Exception {
        withRedis(dir, backend -> {
            var gate = new ServerOwnershipGate(true);
            gate.open(UUID.randomUUID(), UUID.randomUUID(), 30_000L, 0L);
            var config = new WritePathConfig(16, 1, 1L, 10_000L, 1_000L, WaitStrategyType.BLOCKING);
            var store = new DataStoreImpl(config, Logger.getLogger("RedisGuard"))
                    .withDefaultExtensionBackend(backend).withOwnershipGate(gate);
            store.start();
            try {
                record Scope(Runnable onBind) {
                    @Override public String toString() {
                        onBind.run();
                        return "a:b";
                    }
                }
                var stable = new Scope(() -> {});
                var revoke = new Scope(() -> {
                    gate.close("ownership changed");
                    gate.open(UUID.randomUUID(), UUID.randomUUID(), 30_000L, 0L);
                });
                var handle = store.extensionHandle(new ExtensionId("example"));
                var labels = handle.register("labels", KeyValueScoped.<Scope, String>builder()
                        .name("labels").scope(Scope.class).value(String.class, Codecs.utf8String()).build());
                handle.execute(labels.put(stable, "c", "mode", "original")).toCompletableFuture().get(5, TimeUnit.SECONDS);
                handle.submit(labels, e -> e.scope(revoke).scopeKey("c").key("mode").value("stale"));
                assertEquals(0, store.drain(5000L));
                assertEquals(1L, store.metrics().droppedOnErrorTotal());
                for (var operation : List.of(labels.put(revoke, "c", "mode", "stale"),
                        labels.putAll(revoke, "c", Map.of("mode", "stale")),
                        labels.remove(revoke, "c", "mode"), labels.removeAll(revoke, "c"))) {
                    var future = handle.execute(operation).toCompletableFuture();
                    assertThrows(ExecutionException.class, () -> future.get(5, TimeUnit.SECONDS));
                }
                assertEquals(Optional.of("original"), handle.execute(labels.get(stable, "c", "mode"))
                        .toCompletableFuture().get(5, TimeUnit.SECONDS));
            } finally {
                store.flushAndClose(2000L);
            }
        });
    }

    @Test
    void onlyCompletedIndexBackfillIsReusedAndDropClearsIt(@TempDir Path dir) throws Exception {
        withRedis(dir, backend -> {
            var stream = BuiltinStores.VIOLATIONS;
            var id = BuiltinStores.VIOLATIONS_ID;
            var adapter = backend.adapterFor(stream.kind()).orElseThrow();
            String prefix = backend.keyPrefix() + id.physicalName();
            String marker = prefix + "#time-index-v1";
            try (Jedis j = backend.unwrap(JedisPool.class).orElseThrow().getResource()) {
                adapter.writeHandler(id, stream.kind(), stream).onEvent(event(UuidV7.next(), 42), 0, true);
                AtomicInteger checks = new AtomicInteger();
                assertThrows(BackendException.class, () -> WriteGuard.run(() -> {
                    if (checks.incrementAndGet() == 3) throw new IllegalStateException("before marker");
                }, () -> adapter.ensureStore(id, stream.kind())));
                assertFalse(j.exists(marker));
                adapter.ensureStore(id, stream.kind());
                assertTrue(j.exists(marker));
                checks.set(0);
                WriteGuard.run(checks::incrementAndGet, () -> adapter.ensureStore(id, stream.kind()));
                assertEquals(1, checks.get(), "subsequent startup should do no index writes");
                j.del(prefix + ":__idx:time");
                adapter.ensureStore(id, stream.kind());
                assertEquals(1L, j.zcard(prefix + ":__idx:time"));
                adapter.dropStore(id, stream.kind());
                assertFalse(j.exists(marker));
            }
        });
    }
}
