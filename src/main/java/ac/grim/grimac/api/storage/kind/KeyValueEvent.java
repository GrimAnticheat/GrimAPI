package ac.grim.grimac.api.storage.kind;

import org.jetbrains.annotations.ApiStatus;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

/**
 * Mutable ring-buffer event slot for {@link KeyValueScoped} writes. Slots are
 * pre-allocated and recycled — never retain a reference past the configurer's
 * return.
 * <p>
 * Not {@code final}: {@code SettingEvent} extends this so the KV adapters can
 * accept {@code SETTINGS} category slots through the standard
 * {@code StorageEventHandler<KeyValueEvent<?, ?>>} contract without a runtime
 * {@code ClassCastException}.
 */
@ApiStatus.Experimental
public class KeyValueEvent<S, V> {

    public @Nullable S scope;
    public @Nullable String scopeKey;
    public @Nullable String key;
    public @Nullable V value;
    public long updatedEpochMs;

    /** Set to {@code true} to issue a remove instead of a put. */
    public boolean remove;

    public @NotNull KeyValueEvent<S, V> scope(@NotNull S v) { this.scope = v; return this; }
    public @NotNull KeyValueEvent<S, V> scopeKey(@NotNull String v) { this.scopeKey = v; return this; }
    public @NotNull KeyValueEvent<S, V> key(@NotNull String v) { this.key = v; return this; }
    public @NotNull KeyValueEvent<S, V> value(@NotNull V v) { this.value = v; return this; }
    public @NotNull KeyValueEvent<S, V> updatedEpochMs(long v) { this.updatedEpochMs = v; return this; }
    public @NotNull KeyValueEvent<S, V> remove(boolean v) { this.remove = v; return this; }

    public void clear() {
        scope = null;
        scopeKey = null;
        key = null;
        value = null;
        updatedEpochMs = 0L;
        remove = false;
    }
}
