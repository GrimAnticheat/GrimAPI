package ac.grim.grimac.internal.storage.core;

import ac.grim.grimac.api.storage.DeletionReport;
import ac.grim.grimac.api.storage.backend.ApiVersion;
import ac.grim.grimac.api.storage.backend.Backend;
import ac.grim.grimac.api.storage.backend.BackendConfig;
import ac.grim.grimac.api.storage.backend.BackendContext;
import ac.grim.grimac.api.storage.backend.BackendException;
import ac.grim.grimac.api.storage.backend.KindAdapter;
import ac.grim.grimac.api.storage.backend.StorageEventHandler;
import ac.grim.grimac.api.storage.blob.BlobStore;
import ac.grim.grimac.api.storage.category.BuiltinStores;
import ac.grim.grimac.api.storage.category.Capability;
import ac.grim.grimac.api.storage.category.Category;
import ac.grim.grimac.api.storage.category.KeyValueScopedCategory;
import ac.grim.grimac.api.storage.config.TableNames;
import ac.grim.grimac.api.storage.config.WaitStrategyType;
import ac.grim.grimac.api.storage.config.WritePathConfig;
import ac.grim.grimac.api.storage.event.ViolationEvent;
import ac.grim.grimac.api.storage.extension.ExtensionStoreHandle;
import ac.grim.grimac.api.storage.instance.ServerOwnershipGate;
import ac.grim.grimac.api.storage.kind.DataKind;
import ac.grim.grimac.api.storage.kind.EventStream;
import ac.grim.grimac.api.storage.kind.ops.EventStreamOps;
import ac.grim.grimac.api.storage.kind.Operation;
import ac.grim.grimac.api.storage.model.SettingScope;
import ac.grim.grimac.api.storage.model.VerboseFormat;
import ac.grim.grimac.api.storage.registry.ExtensionId;
import ac.grim.grimac.api.storage.registry.Migration;
import ac.grim.grimac.api.storage.registry.StoreId;
import ac.grim.grimac.internal.storage.backend.sqlite.SqliteBackendConfig;
import ac.grim.grimac.internal.storage.backend.sqlite.v2.SqliteBackend;
import ac.grim.grimac.internal.storage.blob.FileBlobStore;
import ac.grim.grimac.internal.storage.util.UuidV7;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.EnumSet;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.logging.Logger;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DataStoreImplTest {

    private static final WritePathConfig WRITE_CFG =
            new WritePathConfig(8, 1, 1L, 10_000L, 1_000L, WaitStrategyType.BLOCKING);

    @Test
    void abortedFinalSlotFlushesEarlierActiveRows(@TempDir Path dir) throws Exception {
        rejectedSlotPreservesBatch(dir, true);
    }

    @Test
    void abortedMiddleSlotPreservesEarlierActiveRows(@TempDir Path dir) throws Exception {
        rejectedSlotPreservesBatch(dir, false);
    }

    private void rejectedSlotPreservesBatch(Path dir, boolean last) throws Exception {
        SqliteBackend db = openSqlite(dir, "aborted.db");
        WritePathConfig config = new WritePathConfig(512, 256, 1L, 10_000L, 1_000L, WaitStrategyType.BLOCKING);
        ServerOwnershipGate gate = new ServerOwnershipGate(true);
        gate.open(UUID.randomUUID(), UUID.randomUUID(), 30_000L, 0L);
        DataStoreImpl store = new DataStoreImpl(config, Logger.getAnonymousLogger()).withOwnershipGate(gate);
        store.start();
        try {
            Category<ViolationEvent> events = store.registerStore(
                    new StoreId("sample", "events"), BuiltinStores.VIOLATIONS.kind(), db);
            UUID player = UUID.randomUUID();
            UUID session = UUID.randomUUID();
            // The first producer owns the unpublished low sequence. The inner slots are
            // already published when the consumer sees that sequence, forming one batch.
            store.submit(events, first -> {
                first.id(UuidV7.next()).playerUuid(player).sessionId(session).occurredEpochMs(1L);
                for (int i = 1; i < 255; i++) {
                    store.submit(events, row -> row.id(UuidV7.next()).playerUuid(player)
                            .sessionId(session).occurredEpochMs(2L));
                }
                assertThrows(IllegalArgumentException.class, () -> store.submit(events, ignored -> {
                    throw new IllegalArgumentException("producer aborted");
                }));
                if (!last) store.submit(events, next -> next.id(UuidV7.next())
                        .playerUuid(player).sessionId(session).occurredEpochMs(3L));
            });
            assertEquals(0, store.drain(5000L));
            assertEquals(last ? 255L : 256L, store.execute(new EventStreamOps.CountOp(events, "player_uuid", player))
                    .toCompletableFuture().get(5, TimeUnit.SECONDS));
            assertEquals(1L, store.metrics().droppedOnErrorTotal());
        } finally {
            store.flushAndClose(2000L);
            db.close();
        }
    }

    @Test
    void queuedRowsCannotCrossAnOwnershipRecovery(@TempDir Path dir) throws Exception {
        SqliteBackend db = openSqlite(dir, "revoked.db");
        ServerOwnershipGate gate = new ServerOwnershipGate(true);
        gate.open(UUID.randomUUID(), UUID.randomUUID(), 30_000L, 0L);
        DataStoreImpl store = new DataStoreImpl(WRITE_CFG, Logger.getAnonymousLogger()).withOwnershipGate(gate);
        store.start();
        try {
            Category<ViolationEvent> events = store.registerStore(
                    new StoreId("sample", "events"), BuiltinStores.VIOLATIONS.kind(), db);
            UUID player = UUID.randomUUID();
            UUID session = UUID.randomUUID();
            // The producer has claimed a slot, so the inner publish cannot be consumed first.
            store.submit(events, first -> {
                first.id(UuidV7.next()).playerUuid(player).sessionId(session).occurredEpochMs(1L);
                store.submit(events, second -> second.id(UuidV7.next()).playerUuid(player)
                        .sessionId(session).occurredEpochMs(2L));
                gate.close("recovery");
                gate.open(UUID.randomUUID(), UUID.randomUUID(), 30_000L, 0L);
            });
            store.submit(events, next -> next.id(UuidV7.next()).playerUuid(player).sessionId(session).occurredEpochMs(3L));
            assertEquals(0, store.drain(5000L));
            assertEquals(2, store.metrics().droppedOnErrorTotal());
            assertEquals(1L, store.execute(new EventStreamOps.CountOp(events, "player_uuid", player))
                    .toCompletableFuture().get(5, TimeUnit.SECONDS));
        } finally {
            store.flushAndClose(2000L);
            db.close();
        }
    }

    @Test
    void failedDropCanBeRetriedWithoutHoldingLeaseOrLifecycleLocks() throws Exception {
        ServerOwnershipGate gate = new ServerOwnershipGate(true);
        gate.open(UUID.randomUUID(), UUID.randomUUID(), 30_000L, 0L);
        DataStoreImpl store = new DataStoreImpl(WRITE_CFG, Logger.getAnonymousLogger()).withOwnershipGate(gate);
        CapturingViolationBackend db = new CapturingViolationBackend(null);
        StoreId id = new StoreId("ext", "events");
        store.start();
        try {
            Category<ViolationEvent> events = store.registerStore(id, BuiltinStores.VIOLATIONS.kind(), db);
            db.failDrop = true;
            CompletableFuture<Void> drop = CompletableFuture.runAsync(() -> {
                assertThrows(BackendException.class, () -> store.unregisterStore(id));
            });
            assertTrue(db.dropStarted.await(5, TimeUnit.SECONDS));
            try {
                CompletableFuture.runAsync(() -> {
                    gate.close("revoked");
                    store.withOwnershipGate(gate);
                    store.onClose(() -> {});
                }).get(5, TimeUnit.SECONDS);
            } finally {
                db.finishDrop.countDown();
            }
            drop.get(5, TimeUnit.SECONDS);
            assertEquals(id, store.storeIdOf(events));
            assertThrows(IllegalStateException.class, () -> store.registerStore(
                    new StoreId("ext", "another"), BuiltinStores.VIOLATIONS.kind(), db));
            gate.open(UUID.randomUUID(), UUID.randomUUID(), 30_000L, 0L);
            db.failDrop = false;
            store.unregisterStore(id);
            assertFalse(store.registry().ids().contains(id));
        } finally {
            db.finishDrop.countDown();
            store.flushAndClose(1000L);
        }
    }

    @Test
    void directViolationSubmitMintsIdBeforeBackendReceivesEvent() throws Exception {
        CapturingViolationBackend backend = new CapturingViolationBackend(null);
        DataStoreImpl store = routedStore(backend);
        store.start();
        try {
            store.submit(BuiltinStores.VIOLATIONS, event -> event
                    .sessionId(UUID.randomUUID())
                    .playerUuid(UUID.randomUUID())
                    .checkId(7)
                    .vl(1.0)
                    .occurredEpochMs(1_700_000_000_000L));

            assertTrue(backend.await(2_000L), "backend received violation event");
            assertNotNull(backend.id.get(), "DataStore submit path fills violation id");
        } finally {
            store.flushAndClose(1_000L);
        }
    }

    @Test
    void queuedSubmitIsDroppedIfOwnershipClosesBeforeRingDispatch() throws Exception {
        CapturingViolationBackend backend = new CapturingViolationBackend(null);
        ServerOwnershipGate gate = new ServerOwnershipGate(true);
        gate.open(UUID.randomUUID(), UUID.randomUUID(), 30_000L, 0L);

        DataStoreImpl store = routedStore(backend);
        store.withOwnershipGate(gate);
        store.start();
        try {
            store.submit(BuiltinStores.VIOLATIONS, event -> {
                event.sessionId(UUID.randomUUID())
                        .playerUuid(UUID.randomUUID())
                        .checkId(7)
                        .vl(1.0)
                        .occurredEpochMs(1_700_000_000_000L);
                gate.close("lost-ownership");
            });

            assertFalse(backend.await(250L), "backend must not receive writes after ownership closes");
        } finally {
            store.flushAndClose(1_000L);
        }
    }

    @Test
    void drainWaitsForQueuedWritesToReachTheBackend() throws Exception {
        CountDownLatch release = new CountDownLatch(1);
        CapturingViolationBackend backend = new CapturingViolationBackend(release);
        DataStoreImpl store = routedStore(backend);
        store.start();
        try {
            store.submit(BuiltinStores.VIOLATIONS, event -> event
                    .sessionId(UUID.randomUUID())
                    .playerUuid(UUID.randomUUID())
                    .checkId(7)
                    .vl(1.0)
                    .occurredEpochMs(1_700_000_000_000L));
            assertTrue(backend.await(2_000L), "backend must have started consuming the write");
            assertEquals(1, store.drain(200L), "a write the backend still holds counts as queued");
            release.countDown();
            assertEquals(0, store.drain(2_000L), "drain returns once the backend has consumed the write");
        } finally {
            store.flushAndClose(1_000L);
        }
    }

    @Test
    void cachedBlobStoreRespectsOwnershipGateMidWriteAndFlushAndClose(@TempDir Path blobRoot) throws Exception {
        CapturingViolationBackend backend = new CapturingViolationBackend(null);
        ServerOwnershipGate gate = new ServerOwnershipGate(true);
        gate.open(UUID.randomUUID(), UUID.randomUUID(), 30_000L, 0L);

        DataStoreImpl store = routedStore(backend)
                .withBlobStore(new FileBlobStore(blobRoot))
                .withOwnershipGate(gate);
        BlobStore cached = store.blobStore().orElseThrow();
        ExtensionStoreHandle ext = store.extensionHandle(new ExtensionId("ext-a"), backend);
        BlobStore cachedExt = ext.blobStore().orElseThrow();

        cached.put("archive", "today", new ByteArrayInputStream(new byte[]{1}), BlobStore.BlobPutOptions.EMPTY);
        cachedExt.put("archive", "today", new ByteArrayInputStream(new byte[]{1}), BlobStore.BlobPutOptions.EMPTY);

        // Closing ownership inside producer must abort before publish and clean up temp files.
        assertThrows(IllegalStateException.class, () -> cached.put("archive", "today", out -> {
            out.write(2);
            try (InputStream existing = cached.get("archive", "today")) {
                assertArrayEquals(new byte[]{1}, existing.readAllBytes());
            }
            gate.close("lost-ownership");
        }, BlobStore.BlobPutOptions.EMPTY));
        try (InputStream in = cached.get("archive", "today")) {
            assertArrayEquals(new byte[]{1}, in.readAllBytes());
        }
        assertThrows(IllegalStateException.class, () -> cached.delete("archive", "today"));
        assertNoTempFiles(blobRoot);

        // Same check through a cached extension handle.
        gate.open(UUID.randomUUID(), UUID.randomUUID(), 30_000L, 0L);
        assertThrows(IllegalStateException.class, () -> cachedExt.put("archive", "today", out -> {
            out.write(2);
            gate.close("lost-ownership");
        }, BlobStore.BlobPutOptions.EMPTY));
        try (InputStream in = cachedExt.get("archive", "today")) {
            assertArrayEquals(new byte[]{1}, in.readAllBytes());
        }
        assertNoTempFiles(blobRoot);

        // Same check through InputStream overload.
        gate.open(UUID.randomUUID(), UUID.randomUUID(), 30_000L, 0L);
        InputStream closingStream = new InputStream() {
            private boolean sent;
            @Override public int read() {
                if (!sent) { sent = true; return 2; }
                gate.close("lost-ownership");
                return -1;
            }
        };
        assertThrows(IllegalStateException.class, () ->
                cached.put("archive", "today", closingStream, BlobStore.BlobPutOptions.EMPTY));
        try (InputStream in = cached.get("archive", "today")) {
            assertArrayEquals(new byte[]{1}, in.readAllBytes());
        }
        assertNoTempFiles(blobRoot);

        // After flushAndClose, cached reads, puts, and deletes must all fail closed.
        gate.open(UUID.randomUUID(), UUID.randomUUID(), 30_000L, 0L);
        store.flushAndClose(1_000L);
        assertThrows(IllegalStateException.class, () -> cached.delete("archive", "today"));
        assertThrows(IllegalStateException.class, () ->
                cached.put("archive", "after", new ByteArrayInputStream(new byte[]{3}), BlobStore.BlobPutOptions.EMPTY));
        assertThrows(IllegalStateException.class, () -> cached.get("archive", "today"));
        assertThrows(IllegalStateException.class, () -> cachedExt.delete("archive", "today"));
    }

    @Test
    void pausedBlobWriterCannotOverwriteNewerLeaseAfterOwnershipRecovery(@TempDir Path blobRoot) throws Exception {
        CapturingViolationBackend backend = new CapturingViolationBackend(null);
        ServerOwnershipGate gate = new ServerOwnershipGate(true);
        UUID startupA = UUID.randomUUID();
        UUID fenceA = UUID.randomUUID();
        gate.open(startupA, fenceA, 30_000L, 0L);

        DataStoreImpl store = routedStore(backend)
                .withBlobStore(new FileBlobStore(blobRoot))
                .withOwnershipGate(gate);
        try {
            BlobStore cached = store.blobStore().orElseThrow();

            // Same-lease extend during producer must still publish cleanly.
            cached.put("archive", "extended", out -> {
                out.write(7);
                gate.extend(startupA, fenceA, 30_000L, 0L);
            }, BlobStore.BlobPutOptions.EMPTY);
            try (InputStream in = cached.get("archive", "extended")) {
                assertArrayEquals(new byte[]{7}, in.readAllBytes());
            }

            // Ownership recovery (close -> open new lease) while Thread 1 is paused mid-producer.
            CountDownLatch paused = new CountDownLatch(1);
            CountDownLatch resume = new CountDownLatch(1);
            AtomicReference<Throwable> staleFailure = new AtomicReference<>();
            Thread staleWriter = new Thread(() -> {
                try {
                    cached.put("archive", "today", out -> {
                        out.write(3);
                        paused.countDown();
                        try {
                            assertTrue(resume.await(5, TimeUnit.SECONDS));
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            throw new RuntimeException(e);
                        }
                    }, BlobStore.BlobPutOptions.EMPTY);
                } catch (Throwable t) {
                    staleFailure.set(t);
                }
            });
            staleWriter.start();
            assertTrue(paused.await(5, TimeUnit.SECONDS));

            gate.close("ownership-recovery");
            gate.open(UUID.randomUUID(), UUID.randomUUID(), 30_000L, 0L);
            cached.put("archive", "today", new ByteArrayInputStream(new byte[]{4}), BlobStore.BlobPutOptions.EMPTY);
            try (InputStream in = cached.get("archive", "today")) {
                assertArrayEquals(new byte[]{4}, in.readAllBytes());
            }

            resume.countDown();
            staleWriter.join(5_000L);
            assertFalse(staleWriter.isAlive());
            assertTrue(staleFailure.get() instanceof IllegalStateException,
                    "expected stale lease publish rejection, got: " + staleFailure.get());
            try (InputStream in = cached.get("archive", "today")) {
                assertArrayEquals(new byte[]{4}, in.readAllBytes());
            }
            assertNoTempFiles(blobRoot);
        } finally {
            store.flushAndClose(1_000L);
        }
    }

    @Test
    void unregisterStoreRejectsClosedOwnershipAndOwnershipLossWhileDraining(@TempDir Path dir) throws Exception {
        SqliteBackend sqlite = openSqlite(dir, "unregister.db");
        ServerOwnershipGate gate = new ServerOwnershipGate(true);
        gate.open(UUID.randomUUID(), UUID.randomUUID(), 30_000L, 0L);

        DataStoreImpl store = new DataStoreImpl(WRITE_CFG, Logger.getLogger("UnregisterTest"))
                .withOwnershipGate(gate)
                .withDefaultExtensionBackend(sqlite);
        store.start();
        try {
            ExtensionStoreHandle ext = store.extensionHandle(new ExtensionId("ext-a"), sqlite);
            KeyValueScopedCategory<String, String> prefs = ext.registerStrings("preferences");
            ext.execute(prefs.put("global", "default", "theme", "dark")).toCompletableFuture().join();

            // 1. Ownership already closed -> unregister must reject without removing route or dropping table.
            gate.close("lost-ownership");
            assertThrows(IllegalStateException.class, () -> ext.unregister("preferences"));
            assertEquals(Optional.of("dark"),
                    ext.execute(prefs.get("global", "default", "theme")).toCompletableFuture().join());
        } finally {
            store.flushAndClose(1_000L);
            sqlite.close();
        }

        // 2. Ownership lost while ring is draining -> abort dropStore and restore route.
        CountDownLatch consumerStarted = new CountDownLatch(1);
        CountDownLatch releaseConsumer = new CountDownLatch(1);
        AtomicReference<Boolean> dropped = new AtomicReference<>(false);
        CapturingViolationBackend slowBackend = new CapturingViolationBackend(releaseConsumer, consumerStarted, dropped);
        ServerOwnershipGate drainGate = new ServerOwnershipGate(true);
        drainGate.open(UUID.randomUUID(), UUID.randomUUID(), 30_000L, 0L);

        DataStoreImpl drainStore = new DataStoreImpl(WRITE_CFG, Logger.getLogger("UnregisterDrainTest"))
                .withOwnershipGate(drainGate);
        drainStore.start();
        try {
            StoreId customId = new StoreId("ext-b", "events");
            Category<ViolationEvent> customCat = drainStore.registerStore(
                    customId, BuiltinStores.VIOLATIONS.kind(), slowBackend);
            drainStore.submit(customCat, e -> e.id(UuidV7.next()).sessionId(UUID.randomUUID())
                    .playerUuid(UUID.randomUUID()).checkId(1).vl(1.0).occurredEpochMs(100L));
            assertTrue(consumerStarted.await(5, TimeUnit.SECONDS));

            AtomicReference<Throwable> unregisterError = new AtomicReference<>();
            Thread unregisterThread = new Thread(() -> {
                try {
                    drainStore.unregisterStore(customId);
                } catch (Throwable t) {
                    unregisterError.set(t);
                }
            });
            unregisterThread.start();
            Thread.sleep(50L);
            drainGate.close("lost-during-drain");
            releaseConsumer.countDown();
            unregisterThread.join(5_000L);

            assertTrue(unregisterError.get() instanceof IllegalStateException,
                    "expected ownership rejection during drain, got: " + unregisterError.get());
            assertFalse(dropped.get(), "dropStore must not run after ownership is lost while draining");
            assertEquals(customId, drainStore.storeIdOf(customCat), "route must be restored when unregister aborts");
        } finally {
            drainStore.flushAndClose(1_000L);
        }
    }

    @Test
    void forgetPlayerCountsAndDeletesViolationsWithoutSessions(@TempDir Path dir) throws Exception {
        SqliteBackend sqlite = openSqlite(dir, "forget.db");
        DataStoreImpl store = new DataStoreImpl(WRITE_CFG, Logger.getLogger("ForgetPlayerTest"))
                .withV2Routes(V2Routes.builder()
                        .register(BuiltinStores.SESSIONS, BuiltinStores.SESSIONS_ID, BuiltinStores.SESSIONS.kind(), sqlite)
                        .register(BuiltinStores.VIOLATIONS, BuiltinStores.VIOLATIONS_ID, BuiltinStores.VIOLATIONS.kind(), sqlite)
                        .register(BuiltinStores.PLAYER_IDENTITIES, BuiltinStores.PLAYER_IDENTITIES_ID, BuiltinStores.PLAYER_IDENTITIES.kind(), sqlite)
                        .register(BuiltinStores.SETTINGS, BuiltinStores.SETTINGS_ID, BuiltinStores.SETTINGS.kind(), sqlite)
                        .build());
        sqlite.adapterFor(BuiltinStores.SESSIONS.kind()).orElseThrow()
                .ensureStore(BuiltinStores.SESSIONS_ID, BuiltinStores.SESSIONS.kind());
        sqlite.adapterFor(BuiltinStores.VIOLATIONS.kind()).orElseThrow()
                .ensureStore(BuiltinStores.VIOLATIONS_ID, BuiltinStores.VIOLATIONS.kind());
        sqlite.adapterFor(BuiltinStores.PLAYER_IDENTITIES.kind()).orElseThrow()
                .ensureStore(BuiltinStores.PLAYER_IDENTITIES_ID, BuiltinStores.PLAYER_IDENTITIES.kind());
        sqlite.adapterFor(BuiltinStores.SETTINGS.kind()).orElseThrow()
                .ensureStore(BuiltinStores.SETTINGS_ID, BuiltinStores.SETTINGS.kind());
        store.start();
        try {
            UUID player = UUID.randomUUID();
            UUID missingSession = UUID.randomUUID();
            store.submit(BuiltinStores.VIOLATIONS, e -> e.id(UuidV7.next()).sessionId(missingSession)
                    .playerUuid(player).checkId(3).vl(1.5).occurredEpochMs(10L)
                    .verbose("orphan-1").verboseFormat(VerboseFormat.TEXT));
            store.submit(BuiltinStores.VIOLATIONS, e -> e.id(UuidV7.next()).sessionId(missingSession)
                    .playerUuid(player).checkId(3).vl(2.5).occurredEpochMs(20L)
                    .verbose("orphan-2").verboseFormat(VerboseFormat.TEXT));
            assertEquals(0, store.drain(2_000L));

            DeletionReport report = store.forgetPlayer(player).toCompletableFuture().join();
            assertEquals(0, report.sessionsDeleted());
            assertEquals(2, report.violationsDeleted());
            assertEquals(0L, store.execute(BuiltinStores.VIOLATIONS.count("player_uuid", player))
                    .toCompletableFuture().join());
        } finally {
            store.flushAndClose(1_000L);
            sqlite.close();
        }
    }

    @SuppressWarnings("removal")
    private static SqliteBackend openSqlite(Path dir, String file) throws Exception {
        SqliteBackendConfig cfg = new SqliteBackendConfig(file, "WAL", "NORMAL", 5000, 1000, 32, TableNames.DEFAULTS);
        SqliteBackend backend = new SqliteBackend(cfg);
        Logger logger = Logger.getLogger("DataStoreImplTestSqlite");
        backend.init(new BackendContext() {
            @Override public BackendConfig config() { return cfg; }
            @Override public Logger logger() { return logger; }
            @Override public Path dataDirectory() { return dir; }
        });
        return backend;
    }

    private static void assertNoTempFiles(Path root) throws Exception {
        try (Stream<Path> files = Files.walk(root)) {
            assertEquals(List.of(), files.filter(p -> p.getFileName().toString().endsWith(".tmp")).toList());
        }
    }

    private static DataStoreImpl routedStore(Backend backend) {
        V2Routes routes = V2Routes.builder()
                .register(BuiltinStores.VIOLATIONS, BuiltinStores.VIOLATIONS_ID, BuiltinStores.VIOLATIONS.kind(), backend)
                .build();
        return new DataStoreImpl(WRITE_CFG, Logger.getLogger("DataStoreImplTest")).withV2Routes(routes);
    }

    private static final class CapturingViolationBackend implements Backend {
        private volatile boolean failDrop;
        private final CountDownLatch dropStarted = new CountDownLatch(1);
        private final CountDownLatch finishDrop = new CountDownLatch(1);
        private final CountDownLatch seen = new CountDownLatch(1);
        private final AtomicReference<UUID> id = new AtomicReference<>();
        private final @Nullable CountDownLatch release;
        private final @Nullable CountDownLatch started;
        private final @Nullable AtomicReference<Boolean> dropped;

        CapturingViolationBackend(@Nullable CountDownLatch release) {
            this(release, null, null);
        }

        CapturingViolationBackend(
                @Nullable CountDownLatch release,
                @Nullable CountDownLatch started,
                @Nullable AtomicReference<Boolean> dropped) {
            this.release = release;
            this.started = started;
            this.dropped = dropped;
        }

        boolean await(long timeoutMs) throws InterruptedException {
            return seen.await(timeoutMs, TimeUnit.MILLISECONDS);
        }

        @Override public @NotNull String id() { return "capturing"; }
        @Override public @NotNull ApiVersion apiVersion() { return ApiVersion.CURRENT; }
        @Override public @NotNull EnumSet<Capability> capabilities() {
            return EnumSet.of(Capability.KIND_EVENT_STREAM, Capability.MULTI_WRITER);
        }
        @Override public void init(@NotNull BackendContext ctx) {}
        @Override public void flush() {}
        @Override public void close() {}
        @Override public <X> @NotNull Optional<X> unwrap(@NotNull Class<X> type) { return Optional.empty(); }

        @Override
        @SuppressWarnings({"unchecked", "rawtypes"})
        public <K extends DataKind<?, ?>> @NotNull Optional<KindAdapter<K>> adapterFor(@NotNull K kind) {
            if (!(kind instanceof EventStream<?, ?>)) return Optional.empty();
            return Optional.of((KindAdapter) new KindAdapter<EventStream<?, ?>>() {
                @Override public @NotNull Class<EventStream<?, ?>> kindType() { return (Class) EventStream.class; }
                @Override public @NotNull EnumSet<Capability> subcapabilities() { return EnumSet.of(Capability.KIND_EVENT_STREAM); }
                @Override public void ensureStore(@NotNull StoreId id, @NotNull EventStream<?, ?> k) {}
                @Override public void dropStore(@NotNull StoreId id, @NotNull EventStream<?, ?> k) throws BackendException {
                    if (failDrop) {
                        dropStarted.countDown();
                        try {
                            assertTrue(finishDrop.await(10, TimeUnit.SECONDS));
                        } catch (InterruptedException interrupted) {
                            Thread.currentThread().interrupt();
                        }
                        throw new BackendException("simulated transient failure");
                    }
                    if (dropped != null) dropped.set(true);
                }
                @Override public @NotNull List<Migration<EventStream<?, ?>>> migrations(@NotNull EventStream<?, ?> k) { return List.of(); }
                @Override public <R> R execute(@NotNull StoreId id, @NotNull EventStream<?, ?> k, @NotNull Operation<R> op) {
                    throw new UnsupportedOperationException(op.toString());
                }
                @Override public <E> @NotNull StorageEventHandler<E> writeHandler(
                        @NotNull StoreId storeId, @NotNull EventStream<?, ?> k, @NotNull Category<E> cat) {
                    return (StorageEventHandler<E>) (StorageEventHandler<ViolationEvent>) (event, seq, end) -> {
                        id.set(event.id());
                        seen.countDown();
                        if (started != null) started.countDown();
                        if (release != null) {
                            try { release.await(5, TimeUnit.SECONDS); }
                            catch (InterruptedException e) { Thread.currentThread().interrupt(); }
                        }
                    };
                }
            });
        }
    }
}
