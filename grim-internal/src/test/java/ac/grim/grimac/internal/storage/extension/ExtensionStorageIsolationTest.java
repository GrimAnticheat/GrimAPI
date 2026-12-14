package ac.grim.grimac.internal.storage.extension;

import ac.grim.grimac.api.storage.backend.Backend;
import ac.grim.grimac.api.storage.backend.BackendConfig;
import ac.grim.grimac.api.storage.backend.BackendContext;
import ac.grim.grimac.api.storage.blob.BlobRef;
import ac.grim.grimac.api.storage.blob.BlobStore;
import ac.grim.grimac.api.storage.category.BuiltinStores;
import ac.grim.grimac.api.storage.category.Capability;
import ac.grim.grimac.api.storage.category.EventStreamCategory;
import ac.grim.grimac.api.storage.category.KeyValueScopedCategory;
import ac.grim.grimac.api.storage.codec.Codecs;
import ac.grim.grimac.api.storage.config.TableNames;
import ac.grim.grimac.api.storage.config.WaitStrategyType;
import ac.grim.grimac.api.storage.config.WritePathConfig;
import ac.grim.grimac.api.storage.event.BinaryEvent;
import ac.grim.grimac.api.storage.extension.ExtensionStoreHandle;
import ac.grim.grimac.api.storage.kind.KeyValueScoped;
import ac.grim.grimac.api.storage.model.BinaryRecord;
import ac.grim.grimac.api.storage.query.Cursor;
import ac.grim.grimac.api.storage.query.Page;
import ac.grim.grimac.api.storage.registry.ExtensionId;
import ac.grim.grimac.api.storage.registry.StoreId;
import ac.grim.grimac.internal.storage.backend.sql.v2.dialect.PostgresDialect;
import ac.grim.grimac.internal.storage.backend.sqlite.SqliteBackendConfig;
import ac.grim.grimac.internal.storage.backend.sqlite.v2.SqliteBackend;
import ac.grim.grimac.internal.storage.blob.FileBlobStore;
import ac.grim.grimac.internal.storage.core.DataStoreImpl;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.logging.Logger;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class ExtensionStorageIsolationTest {

    private static final WritePathConfig WRITE_CFG =
            new WritePathConfig(64, 16, 10L, 10_000L, 2_000L, WaitStrategyType.BLOCKING);

    @Test
    void physicalAndDerivedSqlNamesAreCollisionFreeAndBounded() {
        assertEquals("grim_violations", StoreId.grim("grim_violations").physicalName());
        assertNotEquals(new StoreId("a_b", "c").physicalName(), new StoreId("a", "b_c").physicalName());
        assertNotEquals(new StoreId("my-ext", "prefs").physicalName(), new StoreId("my_ext", "prefs").physicalName());
        assertNotEquals(new StoreId("MyExt", "prefs").physicalName(), new StoreId("myext", "prefs").physicalName());

        StoreId longA = new StoreId("very_long_extension_namespace_alpha_001", "very_long_store_name_001");
        StoreId longB = new StoreId("very_long_extension_namespace_alpha_001", "very_long_store_name_002");
        assertTrue(longA.physicalName().length() <= 44);
        assertTrue(longB.physicalName().length() <= 44);
        assertNotEquals(longA.physicalName(), longB.physicalName());

        String partIdx = StoreId.boundedIdentifier("idx_" + longA.physicalName() + "_partition_key", 63);
        String tsIdx = StoreId.boundedIdentifier("idx_" + longA.physicalName() + "_ts", 63);
        assertTrue(partIdx.length() <= 63 && tsIdx.length() <= 63);
        assertNotEquals(partIdx, tsIdx);

        PostgresDialect pg = new PostgresDialect();
        String pgIdx1 = pg.physicalIndexName(longA.physicalName(), "by_very_long_secondary_index_one");
        String pgIdx2 = pg.physicalIndexName(longA.physicalName(), "by_very_long_secondary_index_two");
        assertTrue(pgIdx1.length() <= 63 && pgIdx2.length() <= 63);
        assertNotEquals(pgIdx1, pgIdx2);

        assertThrows(IllegalArgumentException.class, () -> new ExtensionId("grim"));
        assertThrows(IllegalArgumentException.class, () -> new ExtensionId("../escape"));
    }

    @Test
    void binaryEventNextIdIsStrictlyMonotonicAcross12BitWrap() {
        UUID prev = BinaryEvent.nextId();
        for (int i = 0; i < 5_000; i++) {
            UUID next = BinaryEvent.nextId();
            int cmp = Long.compareUnsigned(prev.getMostSignificantBits(), next.getMostSignificantBits());
            assertTrue(cmp < 0, "UUIDv7 MSB must strictly increase across 4096-seq wrap at i=" + i);
            prev = next;
        }
    }

    @Test
    void twoExtensionsAreIsolatedAcrossKvBinaryStreamBlobsAndReopen(@TempDir Path dir) throws Exception {
        Path blobRoot = dir.resolve("blobs");
        Backend backend1 = openSqlite(dir, "ext.db");
        DataStoreImpl store1 = new DataStoreImpl(WRITE_CFG, Logger.getLogger("ExtTest1"))
                .withBlobStore(new FileBlobStore(blobRoot))
                .withDefaultExtensionBackend(backend1);
        store1.start();

        BlobRef refA;
        BlobRef refB;
        try {
            ExtensionStoreHandle extA = store1.extensionHandle(new ExtensionId("Alpha"), backend1);
            ExtensionStoreHandle extB = store1.extensionHandle(new ExtensionId("alpha"), backend1);

            KeyValueScopedCategory<String, byte[]> bytesA = extA.registerBytes("prefs");
            KeyValueScopedCategory<String, byte[]> bytesB = extB.registerBytes("prefs");
            KeyValueScopedCategory<String, String> strA = extA.registerStrings("labels");
            KeyValueScopedCategory<String, String> strB = extB.registerStrings("labels");

            extA.execute(bytesA.put("player", "p1", "k", new byte[]{1, 2})).toCompletableFuture().get(5, TimeUnit.SECONDS);
            extB.execute(bytesB.put("player", "p1", "k", new byte[]{9, 9})).toCompletableFuture().get(5, TimeUnit.SECONDS);
            extA.execute(strA.put("global", "g", "title", "Alpha-val")).toCompletableFuture().get(5, TimeUnit.SECONDS);
            extB.execute(strB.put("global", "g", "title", "alpha-val")).toCompletableFuture().get(5, TimeUnit.SECONDS);

            assertArrayEquals(new byte[]{1, 2},
                    extA.execute(bytesA.get("player", "p1", "k")).toCompletableFuture().get(5, TimeUnit.SECONDS).orElseThrow());
            assertArrayEquals(new byte[]{9, 9},
                    extB.execute(bytesB.get("player", "p1", "k")).toCompletableFuture().get(5, TimeUnit.SECONDS).orElseThrow());
            assertEquals("Alpha-val",
                    extA.execute(strA.get("global", "g", "title")).toCompletableFuture().get(5, TimeUnit.SECONDS).orElseThrow());
            assertEquals("alpha-val",
                    extB.execute(strB.get("global", "g", "title")).toCompletableFuture().get(5, TimeUnit.SECONDS).orElseThrow());

            // Cross-extension submit/execute rejected via handle isolation
            assertThrows(SecurityException.class, () -> extA.execute(bytesB.get("player", "p1", "k")));
            assertThrows(SecurityException.class, () -> extA.submit(bytesB, e -> e.key("x")));

            // Identical-timestamp BinaryEvent streaming + UUIDv7 tie-breaker paging
            EventStreamCategory<BinaryEvent, BinaryRecord> streamA = extA.registerBinaryStream("chunks");
            EventStreamCategory<BinaryEvent, BinaryRecord> streamB = extB.registerBinaryStream("chunks");
            long sharedTs = 1_750_000_000_000L;
            for (int i = 0; i < 5; i++) {
                byte val = (byte) i;
                extA.submit(streamA, e -> e.partitionKey("p").occurredEpochMs(sharedTs).payload(new byte[]{val}));
            }
            extB.submit(streamB, e -> e.partitionKey("p").occurredEpochMs(sharedTs).payload(new byte[]{99}));
            assertEquals(0, store1.drain(2_000L));

            // Case-insensitive-safe blob prefixing + cross-extension BlobRef rejection
            BlobStore blobsA = extA.blobStore().orElseThrow();
            BlobStore blobsB = extB.blobStore().orElseThrow();
            refA = blobsA.put("data", "k1", new ByteArrayInputStream("fromA".getBytes(StandardCharsets.UTF_8)), BlobStore.BlobPutOptions.EMPTY);
            refB = blobsB.put("data", "k1", new ByteArrayInputStream("fromB".getBytes(StandardCharsets.UTF_8)), BlobStore.BlobPutOptions.EMPTY);
            assertNotEquals(refA.key(), refB.key());
            assertThrows(SecurityException.class, () -> blobsA.get(refB));
            assertThrows(SecurityException.class, () -> blobsA.size(refB));
            assertThrows(SecurityException.class, () -> blobsA.has(refB));
            assertThrows(SecurityException.class, () -> blobsA.delete(refB));
            assertThrows(IllegalArgumentException.class, () -> blobsA.list("../alpha/data", ""));

            // Declaring supported backends gives no raw driver access.
            assertThrows(IllegalStateException.class, () -> extA.requireBackend(Set.of("mongo")));
            extA.requireBackend(Set.of("sqlite", "postgres"));
            assertThrows(NoSuchMethodException.class, () -> ExtensionStoreHandle.class.getMethod("unwrap", Class.class));
            assertThrows(IllegalStateException.class, () -> blobsA.put("data", "k1", out -> {
                out.write(42);
                extA.close();
            }, BlobStore.BlobPutOptions.EMPTY));
            assertThrows(IllegalStateException.class, () -> extA.execute(strA.get("global", "g", "title")));
            assertThrows(IllegalStateException.class, () -> extA.unregister("labels"));
            assertThrows(IllegalStateException.class, () -> blobsA.delete(refA));
            assertThrows(IllegalStateException.class, () -> blobsA.get(refA));
            assertTrue(blobsB.has(refB));
        } finally {
            store1.flushAndClose(2_000L);
            backend1.close();
        }

        // Reopen SQLite + FileBlobStore from disk and verify persisted data + identical-timestamp pagination
        Backend backend2 = openSqlite(dir, "ext.db");
        DataStoreImpl store2 = new DataStoreImpl(WRITE_CFG, Logger.getLogger("ExtTest2"))
                .withBlobStore(new FileBlobStore(blobRoot))
                .withDefaultExtensionBackend(backend2);
        store2.start();
        try {
            ExtensionStoreHandle extA = store2.extensionHandle(new ExtensionId("Alpha"), backend2);
            ExtensionStoreHandle extB = store2.extensionHandle(new ExtensionId("alpha"), backend2);

            KeyValueScopedCategory<String, String> strA = extA.registerStrings("labels");
            EventStreamCategory<BinaryEvent, BinaryRecord> streamA = extA.registerBinaryStream("chunks");
            EventStreamCategory<BinaryEvent, BinaryRecord> streamB = extB.registerBinaryStream("chunks");

            assertEquals(Optional.of("Alpha-val"),
                    extA.execute(strA.get("global", "g", "title")).toCompletableFuture().get(5, TimeUnit.SECONDS));

            List<Byte> payloads = new ArrayList<>();
            Cursor cursor = null;
            do {
                Page<BinaryRecord> page = extA.execute(streamA.page("partition_key", "p", cursor, 2))
                        .toCompletableFuture().get(5, TimeUnit.SECONDS);
                for (BinaryRecord rec : page.items()) payloads.add(rec.payload()[0]);
                cursor = page.nextCursor();
            } while (cursor != null);
            assertEquals(List.of((byte) 0, (byte) 1, (byte) 2, (byte) 3, (byte) 4), payloads);
            assertEquals(1L, extB.execute(streamB.count("partition_key", "p")).toCompletableFuture().get(5, TimeUnit.SECONDS));

            try (InputStream in = extA.blobStore().orElseThrow().get(refA)) {
                assertEquals("fromA", new String(in.readAllBytes(), StandardCharsets.UTF_8));
            }
            try (InputStream in = extB.blobStore().orElseThrow().get(refB)) {
                assertEquals("fromB", new String(in.readAllBytes(), StandardCharsets.UTF_8));
            }
        } finally {
            store2.flushAndClose(2_000L);
            backend2.close();
        }
    }

    @Test
    void preStartRegistrationUnregisterConflictsAndCapabilityGuards(@TempDir Path dir) throws Exception {
        Backend sqlite = openSqlite(dir, "lifecycle.db");
        DataStoreImpl store = new DataStoreImpl(WRITE_CFG, Logger.getLogger("ExtLife"));
        try {
            // No default extension backend configured -> fail loud instead of guessing
            assertThrows(IllegalStateException.class, () -> store.extensionHandle(new ExtensionId("alpha")));

            // Pre-start registration works once start() is called
            ExtensionStoreHandle ext = store.extensionHandle(new ExtensionId("alpha"), sqlite);
            assertTrue(ext.blobStore().isEmpty());
            store.withBlobStore(new FileBlobStore(dir.resolve("first")));
            BlobStore first = ext.blobStore().orElseThrow();
            first.put("notes", "item", out -> out.write(42), BlobStore.BlobPutOptions.EMPTY);
            store.withBlobStore(new FileBlobStore(dir.resolve("second")));
            assertFalse(ext.blobStore().orElseThrow().has("notes", "item"));
            KeyValueScopedCategory<String, String> pre = ext.registerStrings("pre");
            store.start();
            ext.execute(pre.put("s", "k", "f", "ok")).toCompletableFuture().get(5, TimeUnit.SECONDS);
            assertEquals(Optional.of("ok"), ext.execute(pre.get("s", "k", "f")).toCompletableFuture().get(5, TimeUnit.SECONDS));

            // Schema conflict on same store name fails loud
            assertThrows(IllegalStateException.class, () -> ext.registerBytes("pre"));

            // Missing capability on backend fails loud
            Backend noKv = mock(Backend.class);
            when(noKv.id()).thenReturn("no-kv");
            when(noKv.capabilities()).thenReturn(EnumSet.noneOf(Capability.class));
            ExtensionStoreHandle limited = store.extensionHandle(new ExtensionId("beta"), noKv);
            assertThrows(IllegalStateException.class, () -> limited.registerStrings("prefs"));

            // Unregister removes store & drops table; builtin unregister is refused
            ext.unregister("pre");
            assertFalse(store.registry().ids().contains(new StoreId("alpha", "pre")));
            assertThrows(IllegalArgumentException.class, () -> store.unregisterStore(BuiltinStores.VIOLATIONS_ID));

            // Unsupported KV value type rejected at build time
            assertThrows(IllegalArgumentException.class, () -> KeyValueScoped.<String, BinaryRecord>builder()
                    .name("bad")
                    .scope(String.class)
                    .value(BinaryRecord.class, Codecs.of(BinaryRecord.class))
                    .build());
        } finally {
            store.flushAndClose(2_000L);
            sqlite.close();
        }
    }

    private static SqliteBackend openSqlite(Path dir, String file) throws Exception {
        SqliteBackendConfig cfg = new SqliteBackendConfig(file, "WAL", "NORMAL", 5000, 1000, 32, TableNames.DEFAULTS);
        SqliteBackend backend = new SqliteBackend(cfg);
        Logger logger = Logger.getLogger("ExtSqlite");
        backend.init(new BackendContext() {
            @Override public BackendConfig config() { return cfg; }
            @Override public Logger logger() { return logger; }
            @Override public Path dataDirectory() { return dir; }
        });
        return backend;
    }
}
