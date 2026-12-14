package ac.grim.grimac.internal.storage.backend.redis.v2;

import ac.grim.grimac.api.storage.backend.BackendConfig;
import ac.grim.grimac.api.storage.backend.BackendException;
import ac.grim.grimac.api.storage.backend.BackendContext;
import ac.grim.grimac.api.storage.backend.KindAdapter;
import ac.grim.grimac.api.storage.backend.StorageEventHandler;
import ac.grim.grimac.api.storage.category.BuiltinStores;
import ac.grim.grimac.api.storage.category.EventStreamCategory;
import ac.grim.grimac.api.storage.category.KeyValueScopedCategory;
import ac.grim.grimac.api.storage.check.CheckCatalogRepairResult;
import ac.grim.grimac.api.storage.codec.Codecs;
import ac.grim.grimac.api.storage.config.TableNames;
import ac.grim.grimac.api.storage.config.WaitStrategyType;
import ac.grim.grimac.api.storage.config.WritePathConfig;
import ac.grim.grimac.api.storage.event.BinaryEvent;
import ac.grim.grimac.api.storage.event.ViolationEvent;
import ac.grim.grimac.api.storage.extension.ExtensionStoreHandle;
import ac.grim.grimac.api.storage.kind.EventStream;
import ac.grim.grimac.api.storage.kind.Granularity;
import ac.grim.grimac.api.storage.kind.ops.EventStreamOps;
import ac.grim.grimac.api.storage.model.BinaryRecord;
import ac.grim.grimac.api.storage.model.VerboseFormat;
import ac.grim.grimac.api.storage.model.ViolationRecord;
import ac.grim.grimac.api.storage.query.Page;
import ac.grim.grimac.api.storage.registry.ExtensionId;
import ac.grim.grimac.api.storage.registry.StoreId;
import ac.grim.grimac.internal.storage.backend.redis.RedisBackendConfig;
import ac.grim.grimac.internal.storage.checks.CheckCatalogRepairRunner;
import ac.grim.grimac.internal.storage.checks.JdbcCheckCatalogRepair;
import ac.grim.grimac.internal.storage.core.DataStoreImpl;
import ac.grim.grimac.internal.storage.util.UuidV7;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;

import java.io.IOException;
import java.net.ServerSocket;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.logging.Logger;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

class RedisStoreLifecycleAndRangeTest {

    @Test
    void scopedDropStoreAndRangeByTimeWithAtomicWrites(@TempDir Path dir) throws Exception {
        withRedis(dir, backend -> {
            EventStream<BinaryEvent, BinaryRecord> kind = EventStream.<BinaryEvent, BinaryRecord>builder()
                    .name("events")
                    .event(BinaryEvent.class, BinaryEvent::new)
                    .record(BinaryRecord.class)
                    .codec(Codecs.of(BinaryRecord.class))
                    .eventToRecord(e -> new BinaryRecord(e.id(), e.partitionKey(), e.occurredEpochMs(), e.payload()))
                    .timestamp("occurred_at")
                    .partition("partition_key")
                    .granularity(Granularity.SECONDS)
                    .build();
            StoreId storeA = new StoreId("ext_a", "events");
            StoreId storeSibling = new StoreId("ext_a", "events2");

            var adapter = backend.adapterFor(kind).orElseThrow();
            String prefix = backend.keyPrefix() + storeA.physicalName() + ":";
            String sibling = backend.keyPrefix() + storeSibling.physicalName() + ":keep";
            try (Jedis j = backend.unwrap(JedisPool.class).orElseThrow().getResource()) {
                j.set(sibling, "unchanged");
            }
            StorageEventHandler<BinaryEvent> writer = adapter.writeHandler(storeA, kind, null);
            UUID id1 = UuidV7.next();
            UUID id2 = UuidV7.next();
            UUID id3 = UuidV7.next();
            writer.onEvent(new BinaryEvent().id(id1).partitionKey("s").occurredEpochMs(100L).payload(new byte[]{1}), 0, false);
            writer.onEvent(new BinaryEvent().id(id2).partitionKey("s").occurredEpochMs(100L).payload(new byte[]{2}), 1, false);
            writer.onEvent(new BinaryEvent().id(id3).partitionKey("s").occurredEpochMs(200L).payload(new byte[]{3}), 2, true);

            // Half-open [100, 200) must return only id1 and id2, paged across identical timestamps.
            Page<BinaryRecord> p1 = adapter.execute(storeA, kind,
                    new EventStreamOps.RangeByTimeOp<>(null, 100L, 200L, null, 1));
            assertEquals(1, p1.items().size());
            assertEquals(id1, p1.items().get(0).id());
            assertNotNull(p1.nextCursor());

            Page<BinaryRecord> p2 = adapter.execute(storeA, kind,
                    new EventStreamOps.RangeByTimeOp<>(null, 100L, 200L, p1.nextCursor(), 1));
            assertEquals(1, p2.items().size());
            assertEquals(id2, p2.items().get(0).id());
            assertNull(p2.nextCursor());

            // Partition paging with page size 1 across same-timestamp events must advance cleanly to a null final cursor.
            Page<BinaryRecord> pp1 = adapter.execute(storeA, kind,
                    new EventStreamOps.PageOp<>(null, "partition_key", "s", null, 1));
            assertEquals(1, pp1.items().size());
            assertEquals(id1, pp1.items().get(0).id());
            assertNotNull(pp1.nextCursor());

            Page<BinaryRecord> pp2 = adapter.execute(storeA, kind,
                    new EventStreamOps.PageOp<>(null, "partition_key", "s", pp1.nextCursor(), 1));
            assertEquals(1, pp2.items().size());
            assertEquals(id2, pp2.items().get(0).id());
            assertNotNull(pp2.nextCursor());

            Page<BinaryRecord> pp3 = adapter.execute(storeA, kind,
                    new EventStreamOps.PageOp<>(null, "partition_key", "s", pp2.nextCursor(), 1));
            assertEquals(1, pp3.items().size());
            assertEquals(id3, pp3.items().get(0).id());
            assertNull(pp3.nextCursor());

            try (Jedis j = backend.unwrap(JedisPool.class).orElseThrow().getResource()) {
                // A failed index command must not leave the hash or earlier indexes behind.
                UUID failed = UuidV7.next();
                j.set(prefix + "by-partition_key:bad", "wrong type");
                assertThrows(BackendException.class, () -> writer.onEvent(
                        new BinaryEvent().id(failed).partitionKey("bad").occurredEpochMs(300L), 3, true));
                assertEquals(0L, j.hlen(prefix + failed));
                assertEquals(3L, j.zcard(prefix + "__idx:time"));
                assertThrows(BackendException.class, () -> writer.onEvent(
                        new BinaryEvent().id(id3).partitionKey("different").occurredEpochMs(300L), 4, true));
                assertEquals(0L, j.zcard(prefix + "by-partition_key:different"));
                adapter.dropStore(storeA, kind);
                assertTrue(j.keys(RedisKeys.escapeGlob(prefix) + "*").isEmpty());
                assertEquals("unchanged", j.get(sibling));
            }
        });
    }

    private static void verifyPartitionDelete(KindAdapter<EventStream<?, ?>> adapter, ViolationRecord row)
            throws BackendException {
        var stream = BuiltinStores.VIOLATIONS;
        StoreId id = BuiltinStores.VIOLATIONS_ID;
        adapter.execute(id, stream.kind(), stream.deleteByPartition("player_uuid", row.playerUuid()));
        assertEquals(0L, adapter.execute(id, stream.kind(), stream.count("session_id", row.sessionId())));
        assertEquals(0L, adapter.execute(id, stream.kind(), stream.count("check_id", row.checkId())));
        assertTrue(adapter.execute(id, stream.kind(), stream.rangeByTime(0L, Long.MAX_VALUE, null, 2)).items().isEmpty());
    }

    private static void verifyNoPartitionRetention(RedisBackend backend) throws BackendException {
        EventStream<BinaryEvent, BinaryRecord> kind = EventStream.<BinaryEvent, BinaryRecord>builder()
                .name("unpartitioned").event(BinaryEvent.class, BinaryEvent::new).record(BinaryRecord.class)
                .codec(Codecs.of(BinaryRecord.class))
                .eventToRecord(e -> new BinaryRecord(e.id(), e.partitionKey(), e.occurredEpochMs(), e.payload()))
                .timestamp("occurred_at").granularity(Granularity.SECONDS).build();
        var adapter = backend.adapterFor(kind).orElseThrow();
        StoreId id = new StoreId("test", "unpartitioned");
        StorageEventHandler<BinaryEvent> writer = adapter.writeHandler(id, kind, null);
        for (long ts : new long[]{9L, 10L}) {
            writer.onEvent(new BinaryEvent().id(UuidV7.next()).partitionKey("p").occurredEpochMs(ts), ts, true);
        }
        adapter.execute(id, kind, new EventStreamOps.DeleteOlderThanOp(null, 10L));
        Page<BinaryRecord> page = adapter.execute(id, kind, new EventStreamOps.RangeByTimeOp<>(null, 0L, 20L, null, 5));
        assertEquals(List.of(10L), page.items().stream().map(BinaryRecord::occurredEpochMs).toList());
    }

    private static void verifySecondaryIndexStartup(RedisBackend backend) throws BackendException {
        StoreId id = BuiltinStores.PLAYER_IDENTITIES_ID;
        var kind = BuiltinStores.PLAYER_IDENTITIES.kind();
        var adapter = backend.adapterFor(kind).orElseThrow();
        String key = backend.keyPrefix() + id.physicalName() + ":__idx:other_live_writer:lex";
        try (Jedis jedis = backend.unwrap(JedisPool.class).orElseThrow().getResource()) {
            jedis.zadd(key, 0.0, "still-live");
            adapter.ensureStore(id, kind);
            assertEquals(1L, jedis.zcard(key), "starting another writer must not erase a live index");
        }
    }

    @FunctionalInterface
    interface RedisTest {
        void run(RedisBackend backend) throws Exception;
    }

    @SuppressWarnings("removal")
    static void withRedis(Path dir, RedisTest test) throws Exception {
        int port;
        try (ServerSocket socket = new ServerSocket(0)) { port = socket.getLocalPort(); }
        Process redis = null;
        try {
            redis = new ProcessBuilder("redis-server", "--bind", "127.0.0.1", "--port", Integer.toString(port),
                    "--save", "", "--appendonly", "no", "--dir", dir.toString())
                    .redirectErrorStream(true).redirectOutput(dir.resolve("redis.log").toFile()).start();
        } catch (IOException unavailable) {
            assumeTrue(false, "redis-server is required for the real Redis integration test");
        }
        try {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (System.nanoTime() < deadline && redis.isAlive()) {
                try (Jedis j = new Jedis("127.0.0.1", port)) {
                    if ("PONG".equals(j.ping())) break;
                } catch (RuntimeException ignored) {
                    Thread.sleep(20L);
                }
            }

            RedisBackendConfig cfg = new RedisBackendConfig(
                    "127.0.0.1", port, 0, null, null,
                    "test:[a]*?:" + UUID.randomUUID() + ":", 2000, 16, false, TableNames.DEFAULTS);
            RedisBackend backend = new RedisBackend(cfg);
            Logger logger = Logger.getLogger("RealRedisTest");
            backend.init(new BackendContext() {
                @Override public BackendConfig config() { return cfg; }
                @Override public Logger logger() { return logger; }
                @Override public Path dataDirectory() { return dir; }
            });
            try {
                test.run(backend);
            } finally {
                backend.close();
            }
        } finally {
            if (redis != null) {
                redis.destroy();
                if (!redis.waitFor(5, TimeUnit.SECONDS)) redis.destroyForcibly();
            }
        }
    }

    @Test
    void realRedisUnregisterDropsStringsAndBinaryStreamAndSupportsRangeByTime(@TempDir Path dir) throws Exception {
        withRedis(dir, backend -> {
            Logger logger = Logger.getLogger("RealRedisTest");
            DataStoreImpl store = new DataStoreImpl(
                    new WritePathConfig(8, 1, 1L, 10_000L, 1_000L, WaitStrategyType.BLOCKING), logger)
                    .withDefaultExtensionBackend(backend);
            store.start();
            try {
                ExtensionStoreHandle ext = store.extensionHandle(new ExtensionId("ext-redis"), backend);
                KeyValueScopedCategory<String, String> strings = ext.registerStrings("preferences");
                EventStreamCategory<BinaryEvent, BinaryRecord> stream = ext.registerBinaryStream("events");

                ext.execute(strings.put("global", "g", "mode", "fast")).toCompletableFuture().join();
                ext.execute(strings.put("a:b", "c", "mode", "first")).toCompletableFuture().join();
                ext.execute(strings.put("a", "b:c", "mode", "second")).toCompletableFuture().join();
                ext.execute(strings.putAll("a", "b:c", Map.of())).toCompletableFuture().join();
                assertEquals(Optional.of("second"), ext.execute(strings.get("a", "b:c", "mode")).toCompletableFuture().join());
                ext.execute(strings.removeAll("a", "b:c")).toCompletableFuture().join();
                assertEquals(Optional.of("first"), ext.execute(strings.get("a:b", "c", "mode")).toCompletableFuture().join());
                UUID e1 = UuidV7.next();
                UUID e2 = UuidV7.next();
                ext.submit(stream, e -> e.id(e1).partitionKey("k").occurredEpochMs(100L).payload(new byte[]{10}));
                ext.submit(stream, e -> e.id(e2).partitionKey("k").occurredEpochMs(100L).payload(new byte[]{20}));
                assertEquals(0, store.drain(2_000L));

                Page<BinaryRecord> page1 = ext.execute(stream.rangeByTime(0L, 500L, null, 1)).toCompletableFuture().join();
                assertEquals(1, page1.items().size());
                assertArrayEquals(new byte[]{10}, page1.items().get(0).payload());
                assertNotNull(page1.nextCursor());
                Page<BinaryRecord> page2 = ext.execute(stream.rangeByTime(0L, 500L, page1.nextCursor(), 1))
                        .toCompletableFuture().join();
                assertEquals(1, page2.items().size());
                assertArrayEquals(new byte[]{20}, page2.items().get(0).payload());
                assertNull(page2.nextCursor());

                // Partition paging with page size 1 across two same-timestamp events must not loop or over-return.
                Page<BinaryRecord> partPage1 = ext.execute(stream.page("partition_key", "k", null, 1))
                        .toCompletableFuture().join();
                assertEquals(1, partPage1.items().size());
                assertEquals(e1, partPage1.items().get(0).id());
                assertNotNull(partPage1.nextCursor());
                Page<BinaryRecord> partPage2 = ext.execute(stream.page("partition_key", "k", partPage1.nextCursor(), 1))
                        .toCompletableFuture().join();
                assertEquals(1, partPage2.items().size());
                assertEquals(e2, partPage2.items().get(0).id());
                assertNull(partPage2.nextCursor());

                ext.unregister("preferences");
                ext.unregister("events");

                KeyValueScopedCategory<String, String> stringsAgain = ext.registerStrings("preferences");
                EventStreamCategory<BinaryEvent, BinaryRecord> streamAgain = ext.registerBinaryStream("events");
                assertEquals(Optional.empty(),
                        ext.execute(stringsAgain.get("global", "g", "mode")).toCompletableFuture().join());
                assertEquals(0L, ext.execute(streamAgain.count("partition_key", "k")).toCompletableFuture().join());
                assertTrue(ext.execute(streamAgain.rangeByTime(0L, Long.MAX_VALUE, null, 10))
                        .toCompletableFuture().join().items().isEmpty());

                // Violation write through production Redis writeHandler + CheckCatalogRepairRunner must skip __idx:time,
                // move by-check_id index from 7 -> 8, and keep rangeByTime working.
                @SuppressWarnings({"unchecked", "rawtypes"})
                KindAdapter<EventStream<?, ?>> violAdapter =
                        (KindAdapter) backend.adapterFor(BuiltinStores.VIOLATIONS.kind()).orElseThrow();
                StorageEventHandler<ViolationEvent> violWriter = violAdapter.writeHandler(
                        BuiltinStores.VIOLATIONS_ID, BuiltinStores.VIOLATIONS.kind(), BuiltinStores.VIOLATIONS);
                UUID violId = UuidV7.next();
                violWriter.onEvent(new ViolationEvent()
                        .id(violId)
                        .sessionId(UUID.randomUUID())
                        .playerUuid(UUID.randomUUID())
                        .checkId(7)
                        .vl(2.0)
                        .occurredEpochMs(1_700_000_000_000L)
                        .verbose("flag")
                        .verboseFormat(VerboseFormat.TEXT), 0, true);

                String checkKey = backend.keyPrefix() + BuiltinStores.CHECK_CATALOG_ID.physicalName() + ":sample";
                try (Jedis jedis = backend.unwrap(JedisPool.class).orElseThrow().getResource()) {
                    jedis.hset(checkKey, Map.of("check_id", "8", "stable_key", "sample",
                            "introduced_version", JdbcCheckCatalogRepair.STUB_VERSION));
                }
                assertEquals(1, CheckCatalogRepairRunner.loadCatalogRows(backend).size());
                CheckCatalogRepairResult repair = CheckCatalogRepairRunner.run(backend, Map.of(7, 8), "1.0");
                assertEquals(1L, repair.catalogVersionsUpdated());
                assertEquals(1, repair.mappingsApplied());
                assertEquals(1L, repair.violationsUpdated());
                assertEquals(0L, violAdapter.execute(BuiltinStores.VIOLATIONS_ID, BuiltinStores.VIOLATIONS.kind(),
                        BuiltinStores.VIOLATIONS.count("check_id", 7)));
                assertEquals(1L, violAdapter.execute(BuiltinStores.VIOLATIONS_ID, BuiltinStores.VIOLATIONS.kind(),
                        BuiltinStores.VIOLATIONS.count("check_id", 8)));
                Page<ViolationRecord> repairedPage = violAdapter.execute(
                        BuiltinStores.VIOLATIONS_ID, BuiltinStores.VIOLATIONS.kind(),
                        BuiltinStores.VIOLATIONS.page("check_id", 8, null, 10));
                assertEquals(1, repairedPage.items().size());
                assertEquals(violId, repairedPage.items().get(0).id());
                assertEquals(8, repairedPage.items().get(0).checkId());
                Page<ViolationRecord> ranged = violAdapter.execute(
                        BuiltinStores.VIOLATIONS_ID, BuiltinStores.VIOLATIONS.kind(),
                        BuiltinStores.VIOLATIONS.rangeByTime(0L, Long.MAX_VALUE, null, 10));
                assertEquals(1, ranged.items().size());
                assertEquals(violId, ranged.items().get(0).id());
                ViolationRecord row = ranged.items().get(0);
                assertEquals(8, row.checkId());
                assertAll(
                        () -> verifyPartitionDelete(violAdapter, row),
                        () -> verifyNoPartitionRetention(backend),
                        () -> verifySecondaryIndexStartup(backend));

            } finally {
                store.flushAndClose(1_000L);
            }
        });
    }
}
