package ac.grim.grimac.internal.storage.core;

import ac.grim.grimac.api.storage.backend.BackendException;
import ac.grim.grimac.api.storage.backend.StorageEventHandler;
import ac.grim.grimac.api.storage.instance.ServerOwnershipGate;
import org.jetbrains.annotations.ApiStatus;

import java.util.ArrayList;
import java.util.List;

/** A single consumer owns this buffer. Only snapshots from one active lease may share a flush. */
@ApiStatus.Internal
public abstract class BufferedWriteHandler<E, R> implements StorageEventHandler<E> {
    private int capacity;
    private final List<R> pending = new ArrayList<>();
    private ServerOwnershipGate gate;
    private long generation;

    protected BufferedWriteHandler(int capacity) {
        this.capacity = capacity;
    }

    /** Applied before the ring starts. Respect both the backend and global ceilings. */
    final void limitBatchSize(int limit) {
        capacity = Math.min(capacity, limit);
    }

    protected abstract R encode(E event);
    protected abstract void writeBatch(List<R> rows) throws Exception;

    /** Start a new batch only when the owner or generation changes. */
    final int changeLease(ServerOwnershipGate current, long active) {
        if (current == gate && active == generation) return 0;
        int discarded = pending.size();
        pending.clear();
        gate = current;
        generation = active;
        return discarded;
    }

    /** A rejected slot says nothing about the lease that owns earlier records. */
    final int rejectSlot(ServerOwnershipGate current, boolean endOfBatch) throws BackendException {
        if (gate != current || !current.allowWrites(generation)) return changeLease(null, -1L);
        if (endOfBatch) flush(null);
        return 0;
    }

    /** Direct migration writers have their own operation guard and no ring lease. */
    protected final void verifyLease() {
        WriteGuard.verify();
        if (gate != null && !gate.allowWrites(generation)) {
            throw new IllegalStateException("Write lease expired during batch");
        }
    }

    @Override
    public final void onEvent(E event, long sequence, boolean endOfBatch) throws BackendException {
        try {
            pending.add(encode(event));
        } catch (RuntimeException invalid) {
            // A malformed final event must not strand the valid rows before it.
            if (endOfBatch) flush(invalid);
            throw new BackendException("Cannot encode event", invalid);
        }
        if (endOfBatch || pending.size() >= capacity) flush(null);
    }

    private void flush(RuntimeException invalid) throws BackendException {
        if (pending.isEmpty()) return;
        try {
            verifyLease();
            writeBatch(pending);
        } catch (Exception failure) {
            if (invalid != null) failure.addSuppressed(invalid);
            throw new BatchFailure(pending.size() + (invalid == null ? 0 : 1), failure);
        } finally {
            pending.clear();
        }
    }

    static final class BatchFailure extends BackendException {
        final int count;
        BatchFailure(int count, Throwable cause) {
            super("Failed to write " + count + " events", cause);
            this.count = count;
        }
    }
}
