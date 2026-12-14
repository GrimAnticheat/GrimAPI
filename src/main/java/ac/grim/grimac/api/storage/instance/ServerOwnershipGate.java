package ac.grim.grimac.api.storage.instance;

import org.jetbrains.annotations.ApiStatus;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

/**
 * Local guard for persistent writes. The authoritative state lives in the
 * backend ownership row; this gate prevents stale local writers from accepting
 * new persistence work after ownership is lost or the local lease deadline has
 * passed.
 */
@ApiStatus.Experimental
public final class ServerOwnershipGate {

    private record State(
            boolean open,
            long deadlineNanos,
            @Nullable UUID startupId,
            @Nullable UUID fence,
            long leaseGeneration,
            @NotNull String closeReason) {}

    private final boolean enforced;
    private final LongSupplier nanoTime;
    private volatile State state;

    public ServerOwnershipGate(boolean enforced) {
        this(enforced, System::nanoTime);
    }

    ServerOwnershipGate(boolean enforced, LongSupplier nanoTime) {
        this.nanoTime = nanoTime;
        this.enforced = enforced;
        this.state = enforced
                ? new State(false, 0L, null, null, 0L, "not-open")
                : new State(true, Long.MAX_VALUE, null, null, 0L, "open");
    }

    public static @NotNull ServerOwnershipGate disabled() {
        return new ServerOwnershipGate(false);
    }

    public boolean enforced() {
        return enforced;
    }

    public synchronized void open(@NotNull UUID startupId, @NotNull UUID fence, long ttlMs, long safetyMarginMs) {
        if (!enforced) return;
        state = new State(true, deadlineFromNow(ttlMs, safetyMarginMs), startupId, fence,
                state.leaseGeneration + 1L, "open");
    }

    public synchronized void extend(@NotNull UUID startupId, @NotNull UUID fence, long ttlMs, long safetyMarginMs) {
        if (!enforced) return;
        State cur = state;
        // An explicit close revokes the token, including renewals already in flight.
        if (cur.startupId == null) return;
        if (!startupId.equals(cur.startupId) || !fence.equals(cur.fence)) {
            close("ownership-token-mismatch");
            return;
        }
        boolean continuous = cur.open && cur.deadlineNanos - nanoTime.getAsLong() >= 0L;
        long gen = continuous ? cur.leaseGeneration : cur.leaseGeneration + 1L;
        state = new State(true, deadlineFromNow(ttlMs, safetyMarginMs), startupId, fence, gen, "open");
    }

    public synchronized void close(@NotNull String reason) {
        if (!enforced) return;
        State cur = state;
        state = new State(false, 0L, null, null, cur.leaseGeneration + 1L, reason);
    }

    /**
     * Returns the active lease generation if writes are currently permitted
     * ({@code 0L} when unenforced, {@code > 0L} when enforced and open), or
     * {@code -1L} when closed or expired. Same-lease {@link #extend} preserves
     * the generation; {@link #close} and {@link #open} advance it.
     */
    public long activeLeaseGeneration() {
        if (!enforced) return 0L;
        State cur = state;
        if (!cur.open) return -1L;
        if (cur.deadlineNanos - nanoTime.getAsLong() >= 0L) return cur.leaseGeneration;
        expireIfUnchanged(cur);
        return -1L;
    }

    public boolean allowWrites() {
        return activeLeaseGeneration() >= 0L;
    }

    /** Returns {@code true} iff writes are permitted under the exact {@code expectedLeaseGeneration}. */
    public boolean allowWrites(long expectedLeaseGeneration) {
        if (!enforced) return true;
        long current = activeLeaseGeneration();
        return current >= 0L && current == expectedLeaseGeneration;
    }

    /**
     * Atomically verifies that {@code expectedLeaseGeneration} is still the active
     * lease and runs {@code action} serialized with {@link #open}, {@link #extend},
     * and {@link #close}. Keep {@code action} brief (such as a single atomic rename
     * or unlink — never streaming I/O or fsync).
     */
    public synchronized <E extends Throwable> void runUnderLease(
            long expectedLeaseGeneration,
            @NotNull ThrowingAction<E> action) throws E {
        if (!allowWrites(expectedLeaseGeneration)) {
            throw new IllegalStateException("persistent writes are disabled: " + state.closeReason);
        }
        action.run();
    }

    public @NotNull String closeReason() {
        return state.closeReason;
    }

    @FunctionalInterface
    public interface ThrowingAction<E extends Throwable> {
        void run() throws E;
    }

    private synchronized void expireIfUnchanged(State observed) {
        if (state == observed && observed.deadlineNanos - nanoTime.getAsLong() < 0L) {
            // A successful renewal of the same authoritative lease may recover from
            // local expiry. It must start a fresh generation for pending writes.
            state = new State(false, 0L, observed.startupId, observed.fence,
                    observed.leaseGeneration + 1L, "local-lease-deadline-expired");
        }
    }

    private long deadlineFromNow(long ttlMs, long safetyMarginMs) {
        long usableMs = Math.max(1L, Math.max(0L, ttlMs) - Math.max(0L, safetyMarginMs));
        // nanoTime has an arbitrary origin and wraps. Compare only signed differences.
        return nanoTime.getAsLong() + TimeUnit.MILLISECONDS.toNanos(usableMs);
    }
}
