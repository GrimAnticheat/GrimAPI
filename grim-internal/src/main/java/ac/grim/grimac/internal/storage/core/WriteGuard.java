package ac.grim.grimac.internal.storage.core;

import org.jetbrains.annotations.ApiStatus;

/**
 * Binds a caller's lease and store lifetime checks to a synchronous adapter invocation.
 * Install on the worker that actually calls the adapter. Providers call verify after
 * waiting for resources and again before mutating data or committing a transaction.
 * Direct, unguarded provider calls are still supported for initialization and offline use.
 */
@ApiStatus.Internal
public final class WriteGuard {
    private static final ThreadLocal<Runnable> CURRENT = new ThreadLocal<>();

    private WriteGuard() {}

    public static void verify() {
        Runnable guard = CURRENT.get();
        if (guard != null) guard.run();
    }

    public static <E extends Exception> void run(Runnable guard, Action<E> action) throws E {
        call(guard, () -> {
            action.run();
            return null;
        });
    }

    public static <T, E extends Exception> T call(Runnable guard, Task<T, E> task) throws E {
        Runnable previous = CURRENT.get();
        // Nested operations must not bypass the outer maintenance or registration check.
        Runnable combined = previous == null || previous == guard ? guard : () -> {
            previous.run();
            guard.run();
        };
        combined.run();
        CURRENT.set(combined);
        try {
            return task.call();
        } finally {
            CURRENT.set(previous);
        }
    }

    @FunctionalInterface
    public interface Action<E extends Exception> {
        void run() throws E;
    }

    @FunctionalInterface
    public interface Task<T, E extends Exception> {
        T call() throws E;
    }
}
