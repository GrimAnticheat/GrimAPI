package ac.grim.grimac.internal.storage.core;

import ac.grim.grimac.api.storage.backend.Backend;
import ac.grim.grimac.api.storage.backend.BackendException;
import ac.grim.grimac.api.storage.backend.KindAdapter;
import ac.grim.grimac.api.storage.backend.StorageEventHandler;
import ac.grim.grimac.api.storage.category.BuiltinStores;
import ac.grim.grimac.api.storage.category.Capability;
import ac.grim.grimac.api.storage.category.Category;
import ac.grim.grimac.api.storage.config.WritePathConfig;
import ac.grim.grimac.api.storage.event.BinaryEvent;
import ac.grim.grimac.api.storage.event.CheckCatalogEvent;
import ac.grim.grimac.api.storage.event.PlayerIdentityEvent;
import ac.grim.grimac.api.storage.event.ServerInstanceEvent;
import ac.grim.grimac.api.storage.event.ServerStartupEvent;
import ac.grim.grimac.api.storage.event.SessionEvent;
import ac.grim.grimac.api.storage.event.VerboseSchemaEvent;
import ac.grim.grimac.api.storage.event.ViolationEvent;
import ac.grim.grimac.api.storage.kind.CounterEvent;
import ac.grim.grimac.api.storage.kind.DataKind;
import ac.grim.grimac.api.storage.kind.KeyValueEvent;
import ac.grim.grimac.api.storage.registry.StoreId;
import ac.grim.grimac.internal.storage.backend.sqlite.v2.SqliteBackend;
import ac.grim.grimac.internal.storage.util.UuidV7;
import ac.grim.grimac.api.storage.instance.ServerOwnershipGate;
import com.lmax.disruptor.InsufficientCapacityException;
import com.lmax.disruptor.RingBuffer;
import com.lmax.disruptor.dsl.Disruptor;
import com.lmax.disruptor.dsl.ProducerType;
import org.jetbrains.annotations.ApiStatus;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;
import java.util.function.Consumer;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * One Disruptor ring per routed {@link Category}. Each ring is a MultiProducer
 * buffer of pre-allocated mutable events whose consumer dispatches to the
 * routed {@link KindAdapter}'s {@link StorageEventHandler}.
 * <p>
 * Per-category rings (rather than one ring per backend) keep the SPI ready for
 * extension-declared categories — the consumer shape does not need to grow a
 * {@code switch (category)} as new categories come online.
 */
@ApiStatus.Internal
public final class RingRegistry {

    private final Map<Category<?>, Entry<?>> entries = new ConcurrentHashMap<>();
    /**
     * Per-backend single-thread executors for backends where
     * writerThreads == 1. SQLite serializes at the connection and uses
     * this executor only for ordered asynchronous operations.
     */
    private final Map<String, ExecutorService> singleWriterExecutors = new ConcurrentHashMap<>();
    private final WritePathConfig cfg;
    private final Logger logger;
    private final AtomicLong submittedTotal = new AtomicLong();
    private final AtomicLong droppedOnOverflowTotal = new AtomicLong();
    private volatile ServerOwnershipGate gate = ServerOwnershipGate.disabled();
    private final AtomicLong droppedOnErrorTotal = new AtomicLong();
    private volatile boolean stopped;

    public RingRegistry(@NotNull WritePathConfig cfg, @NotNull Logger logger) {
        this.cfg = cfg;
        this.logger = logger;
    }

    public @NotNull RingRegistry withWriteGate(@NotNull ServerOwnershipGate gate) {
        this.gate = gate;
        return this;
    }

    /**
     * Register a category's ring against a {@link KindAdapter}. Uses raw types
     * internally because the caller ({@link DataStoreImpl}) sources from
     * {@link V2Routes.Route} which exposes wildcard-captured generics. Type
     * safety is guaranteed at route-construction time by
     * {@link V2Routes.Builder#register}.
     */
    @SuppressWarnings({"unchecked", "rawtypes"})
    public synchronized <E> void register(
            @NotNull Category<E> cat,
            @NotNull Backend backend,
            @NotNull KindAdapter adapter,
            @NotNull StoreId storeId,
            @NotNull DataKind kind) throws BackendException {
        if (stopped) throw new BackendException("Storage has stopped");
        if (entries.containsKey(cat)) {
            throw new IllegalStateException("ring already registered for category " + cat.id());
        }
        StorageEventHandler<E> handler = Objects.requireNonNull(
                adapter.writeHandler(storeId, kind, cat), "Missing write handler");
        // SQLite locks the physical connection for the entire transaction. Its ring consumer
        // can bind and batch records directly. Other single-writer providers still need the executor.
        RingConsumer<E> consumer = new RingConsumer<>(handler);
        StorageEventHandler<E> guardedHandler = consumer;
        // A rejected final slot can also flush a batch, so serialize the whole consumer.
        if (!(backend instanceof SqliteBackend) && usesSharedSingleWriter(backend, cat)) {
            ExecutorService exec = singleWriterExecutor(backend.id());
            StorageEventHandler<E> original = guardedHandler;
            guardedHandler = (event, sequence, endOfBatch) -> {
                // The consumer must wait for I/O before the producer can reuse this slot.
                Future<?> done;
                try {
                    done = exec.submit(() -> {
                        original.onEvent(event, sequence, endOfBatch);
                        return null;
                    });
                } catch (RejectedExecutionException e) {
                    throw new BackendException("single-writer submit failed", e);
                }
                try {
                    done.get(); // block until I/O completes
                } catch (ExecutionException e) {
                    Throwable cause = e.getCause();
                    if (cause instanceof BackendException be) throw be;
                    if (cause instanceof RuntimeException re) throw re;
                    throw new BackendException("single-writer handler failed", cause);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new BackendException("single-writer write interrupted", e);
                }
            };
        }
        DisruptorEventHandlerAdapter<E> disruptorAdapter = new DisruptorEventHandlerAdapter<>(
                cat.id(), guardedHandler, cfg.warnRateMs(), logger, System::currentTimeMillis, droppedOnErrorTotal);

        ThreadFactory tf = namedDaemon("grim-datastore-" + backend.id() + "-" + cat.id());
        var factory = cat.newEvent();
        Disruptor<E> disruptor = new Disruptor<>(
                () -> Objects.requireNonNull(factory.get(), "Category event factory returned null"),
                cfg.queueCapacity(),
                tf,
                ProducerType.MULTI,
                WaitStrategies.resolve(cfg.waitStrategy(), Math.max(1L, cfg.flushIntervalMs())));
        disruptor.handleEventsWith(disruptorAdapter);
        RingBuffer<E> ring = disruptor.start();
        entries.put(cat, new Entry<>(cat, backend, disruptor, ring, disruptorAdapter, consumer));
    }

    /**
     * One instance per ring. The consumer owns the current slot and reuses the same
     * verifier and action for all calls, including a flush after a rejected final slot.
     */
    private final class RingConsumer<E> implements StorageEventHandler<E> {
        private final StorageEventHandler<E> handler;
        private final BufferedWriteHandler<?, ?> batch;
        private final ServerOwnershipGate[] owners = new ServerOwnershipGate[cfg.queueCapacity()];
        private final long[] generations = new long[cfg.queueCapacity()];
        private final Runnable verify = this::verify;
        private final WriteGuard.Action<BackendException> write = this::write;
        private volatile boolean retired;
        private ServerOwnershipGate owner;
        private long generation;
        private E current;
        private long sequence;
        private boolean last;

        RingConsumer(StorageEventHandler<E> handler) {
            this.handler = handler;
            batch = handler instanceof BufferedWriteHandler<?, ?> buffered ? buffered : null;
            if (batch != null) batch.limitBatchSize(cfg.batchSize());
        }

        private boolean active() {
            return !retired && owner == gate && owner.allowWrites(generation);
        }

        private void verify() {
            if (!active()) throw new IllegalStateException("Ring stopped or write ownership changed");
        }

        @Override
        public void onEvent(E event, long sequence, boolean endOfBatch) throws BackendException {
            int index = (int) sequence & (owners.length - 1);
            ServerOwnershipGate slotOwner = owners[index];
            owners[index] = null;
            long slotGeneration = generations[index];
            try {
                last = endOfBatch;
                if (retired || slotOwner != gate || !slotOwner.allowWrites(slotGeneration)) {
                    droppedOnErrorTotal.incrementAndGet();
                    if (batch == null) return;
                    if (!active()) {
                        droppedOnErrorTotal.addAndGet(batch.changeLease(null, -1L));
                        return;
                    }
                    // The preceding rows may still belong to an active lease.
                    if (!last) return;
                } else {
                    owner = slotOwner;
                    generation = slotGeneration;
                    if (batch != null) {
                        int discarded = batch.changeLease(owner, generation);
                        if (discarded > 0) droppedOnErrorTotal.addAndGet(discarded);
                    }
                    current = event;
                    this.sequence = sequence;
                }
                WriteGuard.run(verify, write);
            } finally {
                current = null;
                resetIfKnown(event);
            }
        }

        private void write() throws BackendException {
            if (current == null) {
                int discarded = batch.rejectSlot(gate, last);
                if (discarded > 0) droppedOnErrorTotal.addAndGet(discarded);
            } else {
                handler.onEvent(current, sequence, last);
            }
        }
    }

    /** Refuse a destructive drop while a handler could still be writing to the physical store. */
    public synchronized void unregister(Category<?> cat, long timeoutMs) throws BackendException {
        Entry<?> entry = entries.remove(cat);
        if (entry == null) return;
        long remaining = stop(entry, deadline(timeoutMs), false);
        if (remaining > 0) {
            entries.put(cat, entry);
            throw new BackendException("Cannot drop " + cat.id() + " with " + remaining + " writes in flight");
        }
    }

    synchronized void detach(Category<?> cat, long timeoutMs) {
        Entry<?> entry = entries.remove(cat);
        if (entry != null) stop(entry, deadline(timeoutMs), true);
    }

    public @NotNull Executor executorForBackendOperation(
            @NotNull Backend backend,
            @NotNull Category<?> cat,
            @NotNull Executor fallback) {
        return cat == BuiltinStores.CHECK_CATALOG || usesSharedSingleWriter(backend, cat)
                ? singleWriterExecutor(backend.id()) : fallback;
    }

    private static boolean usesSharedSingleWriter(@NotNull Backend backend, @NotNull Category<?> cat) {
        return backend.writerThreads(cat) <= 1
                && !backend.capabilities().contains(Capability.MULTI_WRITER);
    }

    private ExecutorService singleWriterExecutor(@NotNull String backendId) {
        ExecutorService existing = singleWriterExecutors.get(backendId);
        return existing != null ? existing : createWriter(backendId);
    }

    private synchronized ExecutorService createWriter(String backendId) {
        if (stopped) throw new RejectedExecutionException("Storage has stopped");
        return singleWriterExecutors.computeIfAbsent(
                backendId,
                id -> Executors.newSingleThreadExecutor(namedDaemon("grim-datastore-" + id + "-writer")));
    }

    /**
     * Claim a slot on the category's ring and pass it to {@code configurer} for
     * population. Drops and accounts on full ring; never blocks.
     */
    public <E> boolean submit(@NotNull Category<E> cat, @NotNull Consumer<E> configurer) {
        @SuppressWarnings("unchecked")
        Entry<E> e = (Entry<E>) entries.get(cat);
        if (e == null) {
            // Category has no ring — unrouted or unregistered.
            // Silently drop rather than crash the write path.
            droppedOnOverflowTotal.incrementAndGet();
            return false;
        }
        ServerOwnershipGate owner = gate;
        long generation = owner.activeLeaseGeneration();
        if (generation < 0 || stopped) return false;
        long sequence;
        try {
            sequence = e.ring.tryNext();
        } catch (InsufficientCapacityException full) {
            droppedOnOverflowTotal.incrementAndGet();
            return false;
        }
        int index = (int) sequence & (e.consumer.owners.length - 1);
        try {
            e.consumer.owners[index] = null;
            if (stopped || entries.get(cat) != e) return false;
            E slot = e.ring.get(sequence);
            configurer.accept(slot);
            if (cat == BuiltinStores.VIOLATIONS && slot instanceof ViolationEvent event && event.id() == null) {
                event.id(UuidV7.next());
            }
            e.consumer.generations[index] = generation;
            e.consumer.owners[index] = owner;
            submittedTotal.incrementAndGet();
            return true;
        } finally {
            e.ring.publish(sequence);
        }
    }

    /** Release payloads immediately. Infrequently used rings may never wrap. */
    private static void resetIfKnown(Object event) {
        if (event instanceof ViolationEvent v) v.reset();
        else if (event instanceof SessionEvent s) s.reset();
        else if (event instanceof PlayerIdentityEvent p) p.reset();
        else if (event instanceof KeyValueEvent<?, ?> kv) kv.clear();
        else if (event instanceof BinaryEvent b) b.reset();
        else if (event instanceof CheckCatalogEvent c) c.reset();
        else if (event instanceof ServerInstanceEvent i) i.reset();
        else if (event instanceof ServerStartupEvent s) s.reset();
        else if (event instanceof VerboseSchemaEvent v) v.reset();
        else if (event instanceof CounterEvent<?> co) co.clear();
    }

    public int queuedCountFor(@NotNull Category<?> cat) {
        Entry<?> e = entries.get(cat);
        return e == null ? 0 : queuedCount(e);
    }

    /** Waits until every ring's consumer has caught up or the timeout elapses. Returns the events still queued. */
    public int awaitDrain(long timeoutMs) {
        long deadline = deadline(timeoutMs);
        int queued;
        while ((queued = queuedCountTotal()) > 0 && deadline - System.nanoTime() > 0L) LockSupport.parkNanos(1_000_000L);
        return queued;
    }

    public int queuedCountTotal() {
        int sum = 0;
        for (Entry<?> e : entries.values()) sum += queuedCount(e);
        return sum;
    }

    private static int queuedCount(Entry<?> e) {
        return (int) (e.ring.getBufferSize() - e.ring.remainingCapacity());
    }

    public long submittedTotal() { return submittedTotal.get(); }
    public long droppedOnOverflowTotal() { return droppedOnOverflowTotal.get(); }

    public long droppedOnErrorTotal() {
        return droppedOnErrorTotal.get();
    }

    public long writeBatchLatencyMsEmaMax() {
        long max = 0;
        for (Entry<?> e : entries.values()) max = Math.max(max, e.adapter.batchCommitLatencyMsEma());
        return max;
    }

    static long deadline(long timeoutMs) {
        return System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(Math.max(0L, timeoutMs));
    }

    public long shutdown(long drainTimeoutMs) {
        return shutdownBy(deadline(drainTimeoutMs));
    }

    /** Stop producers first, then drain rings before shutting down their shared writers. */
    synchronized long shutdownBy(long deadline) {
        stopped = true;
        long leftover = 0;
        for (Entry<?> entry : entries.values()) leftover += stop(entry, deadline, true);
        entries.clear();
        for (ExecutorService exec : singleWriterExecutors.values()) exec.shutdown();
        for (ExecutorService exec : singleWriterExecutors.values()) awaitShutdown(exec, deadline);
        singleWriterExecutors.clear();
        return leftover;
    }

    static void awaitShutdown(ExecutorService executor, long deadline) {
        try {
            if (executor.awaitTermination(Math.max(0L, deadline - System.nanoTime()), TimeUnit.NANOSECONDS)) return;
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        }
        // Wake a Disruptor thread waiting on an executor task that never started.
        for (Runnable abandoned : executor.shutdownNow()) {
            if (abandoned instanceof Future<?> future) future.cancel(false);
        }
    }

    private long stop(Entry<?> entry, long deadline, boolean force) {
        int remaining;
        while ((remaining = queuedCount(entry)) > 0 && deadline - System.nanoTime() > 0L
                && !Thread.currentThread().isInterrupted()) {
            LockSupport.parkNanos(1_000_000L);
        }
        if (remaining > 0 && !force) return remaining;
        entry.consumer.retired = true;
        entry.disruptor.halt();
        if (remaining > 0) logger.log(Level.WARNING,
                "[grim-datastore] ring " + entry.category.id() + " stopped with " + remaining + " events pending");
        return remaining;
    }

    public boolean hasRing(@NotNull Category<?> cat) {
        return entries.containsKey(cat);
    }

    /**
     * @return the {@link Backend} bound to this category's ring, or null if
     *         the category isn't routed. Diagnostic only — the write path
     *         dispatches through the ring, not this accessor.
     */
    public @Nullable Backend backendFor(@NotNull Category<?> cat) {
        Entry<?> e = entries.get(cat);
        return e == null ? null : e.backend;
    }

    private static ThreadFactory namedDaemon(String prefix) {
        AtomicInteger seq = new AtomicInteger();
        return r -> {
            Thread t = new Thread(r, prefix + "-" + seq.incrementAndGet());
            t.setDaemon(true);
            return t;
        };
    }

    /**
     * {@code backend} is held for diagnostics only; the write path dispatches
     * through {@code disruptor}/{@code ring} which captures the writeHandler
     * at registration time.
     */
    private record Entry<E>(
            Category<E> category,
            Backend backend,
            Disruptor<E> disruptor,
            RingBuffer<E> ring,
            DisruptorEventHandlerAdapter<E> adapter,
            RingConsumer<E> consumer) {}
}
