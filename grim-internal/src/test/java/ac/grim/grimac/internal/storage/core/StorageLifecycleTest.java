package ac.grim.grimac.internal.storage.core;

import ac.grim.grimac.api.storage.backend.BackendException;
import ac.grim.grimac.api.storage.category.KeyValueScopedCategory;
import ac.grim.grimac.api.storage.codec.Codecs;
import ac.grim.grimac.api.storage.config.WaitStrategyType;
import ac.grim.grimac.api.storage.config.WritePathConfig;
import ac.grim.grimac.api.storage.event.BinaryEvent;
import ac.grim.grimac.api.storage.extension.ExtensionStoreHandle;
import ac.grim.grimac.api.storage.instance.ServerOwnershipGate;
import ac.grim.grimac.api.storage.kind.EventStream;
import ac.grim.grimac.api.storage.kind.KeyValueScoped;
import ac.grim.grimac.api.storage.model.BinaryRecord;
import ac.grim.grimac.api.storage.registry.ExtensionId;
import ac.grim.grimac.api.storage.registry.StoreId;
import ac.grim.grimac.internal.storage.backend.SqlTestDatabases;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import javax.sql.DataSource;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.*;

class StorageLifecycleTest {
    private static final ExtensionId EXT = new ExtensionId("example");
    private final ServerOwnershipGate gate = new ServerOwnershipGate(true);
    private final CountDownLatch release = new CountDownLatch(1);
    private SqlTestDatabases.Target db;
    private DataStoreImpl store;
    private ExtensionStoreHandle handle;

    @BeforeEach
    void start(@TempDir Path temp) throws Exception {
        db = SqlTestDatabases.sqlite(temp, "lifecycle.db");
        gate.open(UUID.randomUUID(), UUID.randomUUID(), 30_000L, 0L);
        var config = new WritePathConfig(16, 1, 1L, 10_000L, 100L, WaitStrategyType.BLOCKING);
        store = new DataStoreImpl(config, db.logs().logger()).withDefaultExtensionBackend(db.backend())
                .withOwnershipGate(gate);
        store.start();
        handle = store.extensionHandle(EXT);
    }

    @AfterEach
    void stop() throws Exception {
        release.countDown();
        store.flushAndClose(2000L);
        db.close();
    }

    private void pause(CountDownLatch entered) {
        entered.countDown();
        try {
            if (!release.await(10, TimeUnit.SECONDS)) throw new IllegalStateException("test did not release worker");
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    private void pauseWriter(KeyValueScopedCategory<String, String> category) throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        // Keep the connection until the completion callback has been installed on the writer.
        try (var ignored = db.backend().unwrap(DataSource.class).orElseThrow().getConnection()) {
            handle.execute(category.put("group", "one", "key", "original")).thenRun(() -> pause(entered));
        }
        assertTrue(entered.await(5, TimeUnit.SECONDS));
    }

    @Test
    void queuedDeleteCannotAffectRecreatedTable() throws Exception {
        var old = handle.registerStrings("labels");
        pauseWriter(old);
        var stale = handle.execute(old.removeAll("group", "one")).toCompletableFuture();
        handle.unregister("labels");
        var fresh = handle.registerStrings("labels");
        handle.submit(fresh, e -> e.scope("group").scopeKey("one").key("key").value("replacement"));
        assertEquals(0, store.drain(5000L));
        release.countDown();
        assertThrows(ExecutionException.class, () -> stale.get(5, TimeUnit.SECONDS));
        assertEquals(Optional.of("replacement"),
                handle.execute(fresh.get("group", "one", "key")).toCompletableFuture().get(5, TimeUnit.SECONDS));
    }

    @Test
    void shutdownCompletesAbandonedReadsAndWrites() throws Exception {
        var category = handle.registerStrings("labels");
        pauseWriter(category);
        CountDownLatch readers = new CountDownLatch(2);
        for (int i = 0; i < 2; i++) store.readerExecutor().execute(() -> pause(readers));
        assertTrue(readers.await(5, TimeUnit.SECONDS));
        var read = handle.execute(category.get("group", "one", "key")).toCompletableFuture();
        var write = handle.execute(category.put("group", "one", "key", "late")).toCompletableFuture();
        store.flushAndClose(25L);
        release.countDown();
        assertTrue(write.isCompletedExceptionally());
        assertTrue(read.isCompletedExceptionally());
        String table = new StoreId(EXT.value(), "labels").physicalName();
        try (var c = db.open(); var stmt = c.createStatement(); var rows = stmt.executeQuery("SELECT value FROM " + table)) {
            assertTrue(rows.next());
            assertEquals("original", rows.getString(1));
        }
    }

    @Test
    void ringAndTypedWritesRecheckOwnershipAfterBinding() throws Exception {
        // SQL converts scope while binding the statement, after acquiring the connection.
        class Scope {
            @Override public String toString() {
                gate.close("ownership changed");
                gate.open(UUID.randomUUID(), UUID.randomUUID(), 30_000L, 0L);
                return "group";
            }
        }
        var category = handle.register("labels", KeyValueScoped.<Scope, String>builder()
                .name("labels").scope(Scope.class).value(String.class, Codecs.utf8String()).build());
        handle.submit(category, e -> e.scope(new Scope()).scopeKey("one").key("key").value("stale"));
        assertEquals(0, store.drain(5000L));
        assertEquals(1L, store.metrics().droppedOnErrorTotal());
        var typed = handle.execute(category.put(new Scope(), "one", "key", "stale")).toCompletableFuture();
        assertThrows(ExecutionException.class, () -> typed.get(5, TimeUnit.SECONDS));
        assertEquals(Optional.empty(),
                handle.execute(category.get(new Scope(), "one", "key")).toCompletableFuture().get(5, TimeUnit.SECONDS));
    }

    private static EventStream<BinaryEvent, BinaryRecord> stream(
            Supplier<BinaryEvent> factory, Function<BinaryEvent, String> partition) {
        return EventStream.<BinaryEvent, BinaryRecord>builder().name("stream")
                .event(BinaryEvent.class, factory).record(BinaryRecord.class).codec(Codecs.of(BinaryRecord.class))
                .eventToRecord(e -> new BinaryRecord(e.id(), partition.apply(e), e.occurredEpochMs(), e.payload()))
                .timestamp("occurred_at").partition("partition_key").build();
    }

    @Test
    void timeoutKeepsOriginalRingAndRefusesDestructiveUnregister() throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        var category = handle.register("stream", stream(BinaryEvent::new, e -> {
            pause(entered);
            return "original";
        }));
        handle.submit(category, e -> e.id(BinaryEvent.nextId()));
        assertTrue(entered.await(5, TimeUnit.SECONDS));
        assertThrows(BackendException.class, () -> handle.unregister("stream"));
        release.countDown();
        assertEquals(0, store.drain(5000L));
        assertEquals(1L, handle.execute(category.count("partition_key", "original"))
                .toCompletableFuture().get(5, TimeUnit.SECONDS));
        handle.unregister("stream");
        var replacement = handle.registerBinaryStream("stream");
        assertEquals(0L, handle.execute(replacement.count("partition_key", "original"))
                .toCompletableFuture().get(5, TimeUnit.SECONDS));
    }

    @Test
    void lastHandleCloseReleasesMapperAndRetainsRows() throws Exception {
        var old = handle.register("stream", stream(BinaryEvent::new, e -> "old"));
        var peer = store.extensionHandle(EXT);
        assertSame(old, peer.register("stream", old.kind()));
        handle.close();
        peer.submit(old, e -> e.id(BinaryEvent.nextId()));
        peer.close();
        assertNull(store.storeIdOf(old));

        var next = store.extensionHandle(EXT);
        var fresh = next.register("stream", stream(BinaryEvent::new, e -> "new"));
        assertNotSame(old, fresh);
        next.submit(fresh, e -> e.id(BinaryEvent.nextId()));
        assertEquals(0, store.drain(5000L));
        for (String p : List.of("old", "new")) {
            assertEquals(1L, next.execute(fresh.count("partition_key", p)).toCompletableFuture().get(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void closeDuringFactoryDoesNotLeaveAnUnownedRegistration() {
        assertThrows(IllegalStateException.class, () -> handle.register("stream", stream(() -> {
            handle.close();
            return new BinaryEvent();
        }, e -> "old")));
        assertFalse(store.registry().ids().contains(new StoreId(EXT.value(), "stream")));
        assertNotNull(store.extensionHandle(EXT).registerBinaryStream("stream"));
    }

    @Test
    void runningTypedWritePreventsDestructiveDropOnTimeout() throws Exception {
        CountDownLatch binding = new CountDownLatch(1);
        class Scope {
            @Override public String toString() {
                pause(binding);
                return "group";
            }
        }
        var category = handle.register("labels", KeyValueScoped.<Scope, String>builder()
                .name("labels").scope(Scope.class).value(String.class, Codecs.utf8String()).build());
        var write = handle.execute(category.put(new Scope(), "one", "key", "original")).toCompletableFuture();
        assertTrue(binding.await(5, TimeUnit.SECONDS));
        try {
            assertThrows(BackendException.class, () -> handle.unregister("labels"));
        } finally {
            release.countDown();
        }
        write.get(5, TimeUnit.SECONDS);
        assertEquals(Optional.of("original"),
                handle.execute(category.get(new Scope(), "one", "key")).toCompletableFuture().get(5, TimeUnit.SECONDS));
    }

    @Test
    void failedEventFactoryDoesNotPublishBrokenRoute() {
        assertThrows(IllegalStateException.class, () -> handle.register("stream", stream(
                () -> { throw new IllegalArgumentException("factory failed"); }, e -> "old")));
        assertFalse(store.registry().ids().contains(new StoreId(EXT.value(), "stream")));
        assertNotNull(handle.registerBinaryStream("stream"));
    }

    @Test
    void batchCeilingProtectsEarlierRowAndConsumerClearsPayloads() throws Exception {
        List<BinaryEvent> slots = new ArrayList<>();
        var category = handle.register("stream", stream(() -> {
            BinaryEvent slot = new BinaryEvent();
            slots.add(slot);
            return slot;
        }, e -> "group"));
        UUID id = BinaryEvent.nextId();
        // Keep the lower sequence unpublished until the duplicate is ready, forcing one Disruptor batch.
        handle.submit(category, e -> {
            e.id(id).payload(new byte[64]);
            handle.submit(category, duplicate -> duplicate.id(id).payload(new byte[64]));
        });
        assertThrows(IllegalArgumentException.class, () -> handle.submit(category, e -> {
            e.payload(new byte[64]);
            throw new IllegalArgumentException("aborted producer");
        }));
        assertEquals(0, store.drain(5000L));
        assertEquals(1L, handle.execute(category.count("partition_key", "group"))
                .toCompletableFuture().get(5, TimeUnit.SECONDS));
        assertEquals(2L, store.metrics().droppedOnErrorTotal());
        assertTrue(slots.stream().allMatch(e -> e.payload() == null));
        handle.unregister("stream");
        assertEquals(2L, store.metrics().droppedOnErrorTotal());
    }
}
