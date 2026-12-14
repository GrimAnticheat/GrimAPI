package ac.grim.grimac.internal.storage.core;

import ac.grim.grimac.api.storage.DataStore;
import ac.grim.grimac.api.storage.DataStoreMetrics;
import ac.grim.grimac.api.storage.DeletionReport;
import ac.grim.grimac.api.storage.backend.Backend;
import ac.grim.grimac.api.storage.backend.BackendException;
import ac.grim.grimac.api.storage.backend.KindAdapter;
import ac.grim.grimac.api.storage.blob.BlobStore;
import ac.grim.grimac.api.storage.category.BuiltinStores;
import ac.grim.grimac.api.storage.category.Capability;
import ac.grim.grimac.api.storage.category.Category;
import ac.grim.grimac.api.storage.config.WritePathConfig;
import ac.grim.grimac.api.storage.extension.ExtensionStoreHandle;
import ac.grim.grimac.api.storage.instance.ServerOwnershipGate;
import ac.grim.grimac.api.storage.kind.Counter;
import ac.grim.grimac.api.storage.kind.DataKind;
import ac.grim.grimac.api.storage.kind.Entity;
import ac.grim.grimac.api.storage.kind.EventStream;
import ac.grim.grimac.api.storage.kind.KeyValueScoped;
import ac.grim.grimac.api.storage.kind.Operation;
import ac.grim.grimac.api.storage.kind.ops.CounterOps;
import ac.grim.grimac.api.storage.kind.ops.EntityOps;
import ac.grim.grimac.api.storage.kind.ops.EventStreamOps;
import ac.grim.grimac.api.storage.kind.ops.KeyValueScopedOps;
import ac.grim.grimac.api.storage.model.SettingScope;
import ac.grim.grimac.api.storage.registry.ExtensionId;
import ac.grim.grimac.api.storage.registry.Migration;
import ac.grim.grimac.api.storage.registry.MigrationContext;
import ac.grim.grimac.api.storage.registry.StoreId;
import ac.grim.grimac.api.storage.registry.StoreRegistry;
import ac.grim.grimac.internal.storage.blob.FileBlobStore;
import ac.grim.grimac.internal.storage.blob.GatedBlobStore;
import ac.grim.grimac.internal.storage.category.CounterCategoryImpl;
import ac.grim.grimac.internal.storage.category.EntityCategoryImpl;
import ac.grim.grimac.internal.storage.category.EventStreamCategoryImpl;
import ac.grim.grimac.internal.storage.category.KeyValueScopedCategoryImpl;
import ac.grim.grimac.internal.storage.extension.ExtensionStoreHandleImpl;
import org.jetbrains.annotations.ApiStatus;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.io.IOException;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Unified V2 {@link DataStore}. Hosts per-category Disruptor rings via
 * {@link RingRegistry}, dispatches typed {@link Operation}s through
 * {@link V2Routes}, exposes optional streaming {@link BlobStore} access, and
 * supports dynamic extension store registration via {@link StoreRegistry} and
 * {@link ExtensionStoreHandle}.
 */
@ApiStatus.Internal
public final class DataStoreImpl implements DataStore {

    private final RingRegistry rings;
    private final ExecutorService reader;
    private final AggregateDataStoreMetrics metrics;
    private final long shutdownDrainTimeoutMs;
    private final Logger logger;
    private final List<Runnable> closeListeners = new ArrayList<>();
    private final StoreRegistryImpl registry = new StoreRegistryImpl();
    private final Set<StoreId> changingStores = new HashSet<>();
    private final Map<StoreId, Set<ExtensionStoreHandleImpl>> bindings = new HashMap<>();
    // Null while queued. A running operation pins its category until the adapter returns.
    private final Map<CompletableFuture<?>, Category<?>> operations = new IdentityHashMap<>();
    private final Object blobLifecycleLock = new Object();

    private volatile boolean started;
    private volatile boolean closed;
    private long drainDeadline;
    private volatile ServerOwnershipGate ownershipGate = ServerOwnershipGate.disabled();
    private volatile V2Routes v2Routes = V2Routes.empty();
    private volatile @Nullable GatedBlobStore blobStore;
    private volatile @Nullable Backend defaultExtensionBackend;

    public DataStoreImpl(@NotNull WritePathConfig writePath, @NotNull Logger logger) {
        this.logger = Objects.requireNonNull(logger, "logger");
        this.rings = new RingRegistry(Objects.requireNonNull(writePath, "writePath"), logger)
                .withWriteGate(ownershipGate);
        this.metrics = new AggregateDataStoreMetrics(rings);
        this.shutdownDrainTimeoutMs = writePath.shutdownDrainTimeoutMs();
        AtomicInteger readerSeq = new AtomicInteger();
        this.reader = Executors.newFixedThreadPool(2, r -> {
            Thread t = new Thread(r, "grim-datastore-reader-" + readerSeq.incrementAndGet());
            t.setDaemon(true);
            return t;
        });
    }

    public DataStoreImpl withV2Routes(@NotNull V2Routes v2Routes) {
        this.v2Routes = Objects.requireNonNull(v2Routes, "v2Routes");
        return this;
    }

    public V2Routes v2Routes() { return v2Routes; }

    public DataStoreImpl withBlobStore(@Nullable BlobStore blobStore) {
        this.blobStore = blobStore == null
                ? null
                : new GatedBlobStore(blobStore, this::requireOpen, this::beginWrite);
        return this;
    }

    public DataStoreImpl withDefaultExtensionBackend(@Nullable Backend backend) {
        this.defaultExtensionBackend = backend;
        return this;
    }

    public DataStoreImpl withOwnershipGate(@NotNull ServerOwnershipGate ownershipGate) {
        ServerOwnershipGate gate = Objects.requireNonNull(ownershipGate, "ownershipGate");
        synchronized (blobLifecycleLock) {
            this.ownershipGate = gate;
            this.rings.withWriteGate(gate);
        }
        return this;
    }

    /** Wires one Disruptor ring for every currently routed category and enables live dynamic registration. */
    public synchronized void start() {
        if (closed) throw new IllegalStateException("DataStore is closed");
        if (started) return;
        for (Category<?> cat : v2Routes.categories()) {
            try {
                registerRingFor(cat);
            } catch (BackendException | RuntimeException failure) {
                for (Category<?> installed : v2Routes.categories()) rings.detach(installed, 0L);
                StoreId id = storeIdOf(cat);
                if (id != null && !id.isBuiltin()) {
                    v2Routes = v2Routes.withoutStore(id);
                    bindings.remove(id);
                }
                throw new IllegalStateException("failed to start DataStore ring for " + cat.id(), failure);
            }
        }
        started = true;
    }

    /** Creates an isolated {@link ExtensionStoreHandle} routed to {@code backend}. */
    public @NotNull ExtensionStoreHandle extensionHandle(@NotNull ExtensionId id, @NotNull Backend backend) {
        requireOpen();
        return new ExtensionStoreHandleImpl(id, this, backend);
    }

    /** Creates an isolated {@link ExtensionStoreHandle} routed to the configured default extension backend. */
    public @NotNull ExtensionStoreHandle extensionHandle(@NotNull ExtensionId id) {
        requireOpen();
        if (defaultExtensionBackend == null && blobStore == null) {
            throw new IllegalStateException("No storage backend is available for extensions");
        }
        return new ExtensionStoreHandleImpl(id, this, defaultExtensionBackend);
    }

    /**
     * Dynamically register a store on {@code backend}: validates capabilities,
     * runs {@code ensureStore}, installs the route, and starts its write ring
     * immediately if {@link #start()} has already been called.
     */
    public <E, R, K extends DataKind<E, R>> @NotNull Category<E> registerStore(
            @NotNull StoreId id,
            @NotNull K kind,
            @NotNull Backend backend) {
        return registerStore(id, kind, backend, null);
    }

    @SuppressWarnings("unchecked")
    public <E, R, K extends DataKind<E, R>> @NotNull Category<E> registerStore(
            @NotNull StoreId id, @NotNull K kind, @NotNull Backend backend,
            @Nullable ExtensionStoreHandleImpl owner) {
        WriteLease lease = beginWrite();
        synchronized (this) {
            lease.verify();
            if (owner != null) owner.requireActive();
            if (changingStores.contains(id)) throw new IllegalStateException("Store is being changed: " + id);

            Category<?> existingCat = v2Routes.categoryFor(id);
            if (existingCat != null) {
                V2Routes.Route<?> existingRoute = v2Routes.routeFor(existingCat);
                if (isSameKind(existingRoute.kind(), kind) && existingRoute.backend() == backend) {
                    if (owner != null) bindings.computeIfAbsent(id, ignored -> new HashSet<>()).add(owner);
                    return (Category<E>) existingCat;
                }
                throw new IllegalStateException("conflicting registration for store " + id
                        + " (existing kind=" + existingRoute.kind().name()
                        + " on backend=" + existingRoute.backend().id()
                        + "; attempted kind=" + kind.name()
                        + " on backend=" + backend.id() + ")");
            }
            changingStores.add(id);
        }
        try {
            return installStore(id, kind, backend, lease, owner);
        } finally {
            finishChange(id);
        }
    }

    private <E, R, K extends DataKind<E, R>> Category<E> installStore(
            StoreId id, K kind, Backend backend, WriteLease lease, @Nullable ExtensionStoreHandleImpl owner) {
        EnumSet<Capability> missing = EnumSet.copyOf(kind.requiredCapabilities());
        missing.removeAll(backend.capabilities());
        if (!missing.isEmpty()) {
            throw new IllegalStateException("backend '" + backend.id()
                    + "' lacks required capabilities " + missing + " for store " + id);
        }

        KindAdapter<K> adapter = backend.adapterFor(kind).orElseThrow(
                () -> new IllegalStateException("backend '" + backend.id()
                        + "' has no adapter for kind " + kind.getClass().getSimpleName()));
        try {
            WriteGuard.run(lease::verify, () -> {
                adapter.ensureStore(id, kind);
                List<Migration<K>> migrations = adapter.migrations(kind);
                if (migrations.isEmpty()) return;
                MigrationContext context = backend.unwrap(MigrationContext.class).orElseGet(() -> new MigrationContext() {});
                for (Migration<K> migration : migrations) {
                    WriteGuard.verify();
                    migration.apply(context, id, kind);
                }
            });
        } catch (Exception e) {
            throw new IllegalStateException("Could not prepare " + id + " on " + backend.id(), e);
        }

        Category<E> category = createCategory(id, kind);
        V2Routes.Route<K> route = new V2Routes.Route<>(id, backend, adapter, kind);
        synchronized (this) {
            lease.verify();
            if (owner != null) owner.requireActive();
            // Do not publish a route until its event factory and consumer have started.
            // ensureStore may have opened pre-existing data, so never drop on failure.
            try {
                if (started) rings.register(category, backend, adapter, id, kind);
                // Extension event factories run during ring construction and can revoke the handle.
                lease.verify();
                if (owner != null) owner.requireActive();
                v2Routes = v2Routes.withRoute(category, route);
            } catch (BackendException | RuntimeException failure) {
                rings.detach(category, 0L);
                throw new IllegalStateException("failed to start ring for " + id, failure);
            }
            if (owner != null) bindings.computeIfAbsent(id, ignored -> new HashSet<>()).add(owner);
        }
        return category;
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    public void unregisterStore(@NotNull StoreId id) throws BackendException {
        if (id.isBuiltin()) throw new IllegalArgumentException("cannot unregister builtin store: " + id);
        WriteLease lease = beginWrite();
        Category<?> cat;
        V2Routes.Route<?> route;
        synchronized (this) {
            requireOpen();
            if (changingStores.contains(id)) throw new IllegalStateException("Store is being removed: " + id);
            cat = v2Routes.categoryFor(id);
            if (cat == null) return;
            changingStores.add(id);
            route = v2Routes.routeFor(cat);
            v2Routes = v2Routes.withoutStore(id);
        }
        try {
            // Reserve this ID while draining and dropping. No datastore, blob or lease
            // monitor is held during the backend operation. A failed drop remains retryable.
            awaitOperations(cat);
            if (started) rings.unregister(cat, shutdownDrainTimeoutMs);
            WriteGuard.run(lease::verify, () -> ((KindAdapter) route.adapter()).dropStore(id, route.kind()));
            synchronized (this) {
                bindings.remove(id);
            }
        } catch (BackendException | RuntimeException failure) {
            synchronized (this) {
                if (!closed) {
                    try {
                        if (started && !rings.hasRing(cat)) {
                            rings.register(cat, route.backend(), (KindAdapter) route.adapter(), id, route.kind());
                        }
                        v2Routes = v2Routes.withRoute(cat, route);
                    } catch (BackendException | RuntimeException restart) {
                        bindings.remove(id);
                        failure.addSuppressed(restart);
                    }
                }
            }
            throw failure;
        } finally {
            finishChange(id);
        }
    }

    /** Release runtime bindings on last handle close. Only explicit unregister drops persisted data. */
    public void detach(ExtensionStoreHandleImpl owner) {
        List<StoreId> removed = new ArrayList<>();
        synchronized (this) {
            if (closed) return;
            bindings.forEach((id, users) -> {
                if (users.remove(owner) && users.isEmpty() && changingStores.add(id)) removed.add(id);
            });
        }
        removed.forEach(this::finishChange);
    }

    /** A concurrent close can release the last handle during registration or a failed drop. */
    private void finishChange(StoreId id) {
        Category<?> cat;
        synchronized (this) {
            Set<ExtensionStoreHandleImpl> users = bindings.get(id);
            if (closed || users == null || !users.isEmpty()) {
                changingStores.remove(id);
                notifyAll();
                return;
            }
            bindings.remove(id);
            cat = v2Routes.categoryFor(id);
            v2Routes = v2Routes.withoutStore(id);
        }
        try {
            if (started) rings.detach(cat, shutdownDrainTimeoutMs);
            awaitOperations(cat);
        } catch (BackendException timeout) {
            logger.log(Level.WARNING, "Timed out detaching " + id, timeout);
        } finally {
            synchronized (this) {
                changingStores.remove(id);
                notifyAll();
            }
        }
    }

    private void awaitOperations(Category<?> cat) throws BackendException {
        long deadline = RingRegistry.deadline(shutdownDrainTimeoutMs);
        synchronized (operations) {
            while (operations.containsValue(cat)) {
                long remaining = deadline - System.nanoTime();
                if (remaining <= 0L) throw new BackendException("Operations still running for " + cat.id());
                try {
                    TimeUnit.NANOSECONDS.timedWait(operations, remaining);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new BackendException("Interrupted waiting for " + cat.id(), interrupted);
                }
            }
        }
    }

    /** Returns the {@link StoreId} currently routed for {@code cat}, or {@code null} if unregistered. */
    public @Nullable StoreId storeIdOf(@NotNull Category<?> cat) {
        V2Routes.Route<?> route = v2Routes.routeFor(cat);
        return route == null ? null : route.storeId();
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private <E> void registerRingFor(Category<E> cat) throws BackendException {
        V2Routes.Route<?> route = v2Routes.routeFor(cat);
        rings.register(cat, route.backend(), (KindAdapter) route.adapter(), route.storeId(), route.kind());
    }

    @Override
    public <E> void submit(@NotNull Category<E> cat, @NotNull Consumer<E> configurer) {
        if (!closed) rings.submit(cat, configurer);
    }

    @Override
    public <R> @NotNull CompletionStage<R> execute(@NotNull Operation<R> op) {
        return dispatch(op, null);
    }

    @SuppressWarnings({"rawtypes", "unchecked"})
    private <R> CompletionStage<R> dispatch(Operation<R> op, @Nullable WriteLease requiredLease) {
        boolean isReadShaped = isReadOperation(op);
        ServerOwnershipGate gate = ownershipGate;
        long generation = isReadShaped ? 0L : gate.activeLeaseGeneration();
        if (generation < 0L) {
            return CompletableFuture.failedFuture(new IllegalStateException(
                    "persistent writes are disabled: " + ownershipGate.closeReason()));
        }
        Category<?> cat = op.category();
        V2Routes.Route<? extends DataKind<?, ?>> route = v2Routes.routeFor(cat);
        if (route == null) {
            return CompletableFuture.failedFuture(new IllegalArgumentException(
                    "no route registered for category " + cat.id()
                            + " — operation " + op.getClass().getSimpleName() + " cannot dispatch"));
        }
        CompletableFuture<R> result = new CompletableFuture<>();
        synchronized (operations) {
            if (closed) return CompletableFuture.failedFuture(new IllegalStateException("DataStore is closed"));
            operations.put(result, null);
        }
        Runnable verify = () -> {
            if ((closed && drainDeadline - System.nanoTime() <= 0L)
                    || result.isDone() || v2Routes.routeFor(cat) != route) {
                throw new IllegalStateException("Storage operation cancelled or store detached: " + cat.id());
            }
            if (!isReadShaped && (ownershipGate != gate || !gate.allowWrites(generation))) {
                throw new IllegalStateException("Write ownership changed before dispatch");
            }
            if (requiredLease != null) requiredLease.verify();
        };
        try {
            Executor executor = isReadShaped ? reader : rings.executorForBackendOperation(route.backend(), cat, reader);
            executor.execute(() -> {
                R value;
                try {
                    long start = System.nanoTime();
                    try {
                        synchronized (operations) {
                            // Pair route admission with awaitOperations. A removed route cannot
                            // acquire a new running operation after its drain has completed.
                            if (v2Routes.routeFor(cat) != route) {
                                throw new IllegalStateException("Store detached: " + cat.id());
                            }
                            operations.put(result, cat);
                        }
                        KindAdapter adapter = route.adapter();
                        value = WriteGuard.call(verify, () -> (R) adapter.execute(route.storeId(), route.kind(), op));
                    } finally {
                        // Release the route before invoking any user completion callbacks.
                        finishOperation(result);
                        if (isReadShaped) metrics.observeReadLatencyMs((System.nanoTime() - start) / 1_000_000L);
                    }
                } catch (Throwable failure) {
                    result.completeExceptionally(failure);
                    return;
                }
                result.complete(value);
            });
        } catch (RuntimeException rejected) {
            finishOperation(result);
            result.completeExceptionally(rejected);
        }
        return result;
    }

    private void finishOperation(CompletableFuture<?> result) {
        synchronized (operations) {
            operations.remove(result);
            operations.notifyAll();
        }
    }

    /** Fail-closed read classification: only explicitly enumerated read operations bypass the ownership write gate. */
    private static boolean isReadOperation(@NotNull Operation<?> op) {
        return op instanceof EventStreamOps.PageOp<?>
                || op instanceof EventStreamOps.RangeByTimeOp<?>
                || op instanceof EventStreamOps.CountOp
                || op instanceof EventStreamOps.CountManyOp<?>
                || op instanceof EventStreamOps.CountDistinctOp
                || op instanceof EntityOps.GetByIdOp<?, ?>
                || op instanceof EntityOps.GetManyOp<?, ?>
                || op instanceof EntityOps.FindByIndexOp<?>
                || op instanceof EntityOps.PrefixIndexOp<?>
                || op instanceof EntityOps.CountByIndexOp
                || op instanceof KeyValueScopedOps.GetOp<?, ?>
                || op instanceof KeyValueScopedOps.GetAllOp<?, ?>
                || op instanceof KeyValueScopedOps.CountOp<?>
                || op instanceof CounterOps.GetOp<?>
                || op instanceof CounterOps.GetManyOp<?>;
    }

    @Override
    public @NotNull CompletionStage<DeletionReport> forgetPlayer(@NotNull UUID uuid) {
        WriteLease lease;
        try {
            lease = beginWrite();
        } catch (IllegalStateException unavailable) {
            return CompletableFuture.failedFuture(unavailable);
        }
        String player = uuid.toString();
        CompletionStage<Long> sessions = routed(BuiltinStores.SESSIONS.countByIndex("by_player_started", uuid), 0L, lease);
        CompletionStage<Long> violations = routed(BuiltinStores.VIOLATIONS.count("player_uuid", uuid), 0L, lease);
        CompletionStage<Long> settings = routed(BuiltinStores.SETTINGS.count(SettingScope.PLAYER, player), 0L, lease);
        CompletionStage<Integer> identities = routed(BuiltinStores.PLAYER_IDENTITIES.getById(uuid), Optional.empty(), lease)
                .thenApply(identity -> identity.isPresent() ? 1 : 0);

        // Route each mutation through its own writer. Never block a reader waiting for another reader.
        return sessions.thenCombine(violations, (s, v) -> new DeletionReport(
                        Math.toIntExact(s), Math.toIntExact(v), 0, 0, 0))
                .thenCombine(settings, (counts, n) -> new DeletionReport(counts.sessionsDeleted(),
                        counts.violationsDeleted(), Math.toIntExact(n), 0, 0))
                .thenCombine(identities, (counts, n) -> new DeletionReport(counts.sessionsDeleted(),
                        counts.violationsDeleted(), counts.settingsDeleted(), n, 0))
                .thenCompose(report -> routed(BuiltinStores.VIOLATIONS.deleteByPartition("player_uuid", uuid), null, lease)
                        .thenCompose(v -> routed(BuiltinStores.SESSIONS.deleteByIndex("by_player_started", uuid), null, lease))
                        .thenCompose(v -> routed(BuiltinStores.PLAYER_IDENTITIES.deleteById(uuid), null, lease))
                        .thenCompose(v -> routed(BuiltinStores.SETTINGS.removeAll(SettingScope.PLAYER, player), null, lease))
                        .thenApply(v -> report));
    }

    private <R> CompletionStage<R> routed(Operation<R> op, R fallback, WriteLease lease) {
        if (!v2Routes.contains(op.category())) return CompletableFuture.completedFuture(fallback);
        return dispatch(op, lease);
    }

    private void requireOpen() {
        if (closed) throw new IllegalStateException("DataStore is closed");
    }

    private WriteLease beginWrite() {
        synchronized (blobLifecycleLock) {
            requireOpen();
            return new WriteLease(ownershipGate);
        }
    }

    private final class WriteLease implements FileBlobStore.WriteCommit {
        private final ServerOwnershipGate gate;
        private final long generation;

        private WriteLease(ServerOwnershipGate gate) {
            this.gate = gate;
            this.generation = gate.activeLeaseGeneration();
            if (generation < 0L) throw new IllegalStateException("persistent writes are disabled: " + gate.closeReason());
        }

        @Override
        public void verify() {
            requireOpen();
            if (ownershipGate != gate || !gate.allowWrites(generation)) {
                throw new IllegalStateException("Write lease changed or expired");
            }
        }

        @Override
        public void commit(@NotNull ThrowingIoAction action) throws IOException {
            synchronized (blobLifecycleLock) {
                verify();
                gate.runUnderLease(generation, action::run);
            }
        }
    }

    public Optional<BlobStore> extensionBlobs(Runnable checkHandle) {
        GatedBlobStore files = blobStore;
        return files == null ? Optional.empty() : Optional.of(files.withLifetime(checkHandle));
    }

    @Override
    public @NotNull Optional<BlobStore> blobStore() {
        return Optional.ofNullable(blobStore);
    }

    @Override
    public @NotNull StoreRegistry registry() {
        return registry;
    }

    @Override
    public @NotNull DataStoreMetrics metrics() {
        return metrics;
    }

    /** Waits for queued writes to reach their backends without closing anything. Returns the events still queued. */
    public int drain(long timeoutMs) {
        return closed ? 0 : rings.awaitDrain(timeoutMs);
    }

    /** True once {@link #flushAndClose} has started. */
    public boolean isClosed() { return closed; }

    public synchronized void onClose(@NotNull Runnable listener) {
        if (closed) {
            listener.run();
            return;
        }
        closeListeners.add(listener);
    }

    @Override
    public synchronized void flushAndClose(long drainTimeoutMs) {
        synchronized (blobLifecycleLock) {
            if (closed) return;
            drainDeadline = RingRegistry.deadline(drainTimeoutMs > 0 ? drainTimeoutMs : shutdownDrainTimeoutMs);
            closed = true;
        }
        for (Runnable listener : closeListeners) {
            try {
                listener.run();
            } catch (RuntimeException e) {
                logger.log(Level.WARNING, "[grim-datastore] close listener failed", e);
            }
        }
        closeListeners.clear();
        // Backend shutdown must not overtake DDL that was admitted before close.
        // wait releases the lifecycle monitor so a registration can finish unwinding.
        while (!changingStores.isEmpty()) {
            long remaining = drainDeadline - System.nanoTime();
            if (remaining <= 0L) {
                logger.warning("Timed out waiting for storage changes: " + changingStores);
                break;
            }
            try {
                TimeUnit.NANOSECONDS.timedWait(this, remaining);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                break;
            }
        }
        long leftover = rings.shutdownBy(drainDeadline);
        reader.shutdown();
        RingRegistry.awaitShutdown(reader, drainDeadline);
        // shutdownNow removes queued commands without completing their futures.
        // Fence in-flight adapters before returning control to backend teardown.
        List<CompletableFuture<?>> unfinished;
        synchronized (operations) {
            unfinished = List.copyOf(operations.keySet());
            operations.clear();
            operations.notifyAll();
        }
        for (CompletableFuture<?> result : unfinished) {
            result.completeExceptionally(new IllegalStateException("Storage shut down before operation completed"));
        }
        bindings.clear();

        if (leftover > 0) {
            logger.log(Level.WARNING,
                    "[grim-datastore] shutdown dropped " + leftover + " unwritten records total");
        }
    }

    /** Reader executor for services that need to hop off the caller thread themselves. */
    public ExecutorService readerExecutor() {
        return reader;
    }

    private static boolean isSameKind(@NotNull DataKind<?, ?> a, @NotNull DataKind<?, ?> b) {
        if (a.getClass() != b.getClass()
                || !a.name().equals(b.name())
                || a.eventType() != b.eventType()
                || a.recordType() != b.recordType()) {
            return false;
        }
        if (a instanceof EventStream<?, ?> ea && b instanceof EventStream<?, ?> eb) {
            return ea.timestampField().equals(eb.timestampField())
                    && ea.partitionFields().equals(eb.partitionFields())
                    && ea.granularity() == eb.granularity()
                    && ea.codec().version() == eb.codec().version()
                    && ea.codec().shape().equals(eb.codec().shape());
        }
        if (a instanceof Entity<?, ?, ?> ea && b instanceof Entity<?, ?, ?> eb) {
            return ea.idType() == eb.idType()
                    && ea.secondaryIndexes().equals(eb.secondaryIndexes())
                    && ea.codec().version() == eb.codec().version()
                    && ea.codec().shape().equals(eb.codec().shape());
        }
        if (a instanceof KeyValueScoped<?, ?> ka && b instanceof KeyValueScoped<?, ?> kb) {
            return ka.scopeType() == kb.scopeType() && ka.valueType() == kb.valueType();
        }
        if (a instanceof Counter<?> ca && b instanceof Counter<?> cb) {
            return ca.keyType() == cb.keyType();
        }
        return true;
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private static <E, R, K extends DataKind<E, R>> @NotNull Category<E> createCategory(
            @NotNull StoreId id,
            @NotNull K kind) {
        String catId = id.qualified();
        if (kind instanceof EventStream es) return new EventStreamCategoryImpl<>(catId, id, es);
        if (kind instanceof Entity en) return new EntityCategoryImpl<>(catId, id, en);
        if (kind instanceof KeyValueScoped kv) return new KeyValueScopedCategoryImpl<>(catId, id, kv);
        if (kind instanceof Counter ct) return new CounterCategoryImpl<>(catId, id, ct);
        throw new IllegalArgumentException("unsupported DataKind: " + kind.getClass().getName());
    }

    private final class StoreRegistryImpl implements StoreRegistry {
        @Override
        public @NotNull Set<StoreId> ids() {
            return v2Routes.storeIds();
        }

        @Override
        public @Nullable DataKind<?, ?> kindOf(@NotNull StoreId id) {
            V2Routes.Route<?> route = v2Routes.routeFor(id);
            return route == null ? null : route.kind();
        }
    }
}
