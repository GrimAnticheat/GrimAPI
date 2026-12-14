package ac.grim.grimac.api.storage.category;

import org.jetbrains.annotations.ApiStatus;

/**
 * Capabilities honestly advertised by a {@link ac.grim.grimac.api.storage.backend.Backend}.
 * Every value corresponds to an implemented adapter or runtime guarantee.
 */
@ApiStatus.Experimental
public enum Capability {
    // ---- DataKinds (presence => backend ships a KindAdapter for this Kind) ----
    KIND_EVENT_STREAM,
    KIND_ENTITY,
    KIND_KV_SCOPED,
    KIND_COUNTER,

    // ---- EventStream subcapabilities ----
    EVENT_STREAM_TIMESERIES_NATIVE,
    EVENT_STREAM_TTL_NATIVE,
    EVENT_STREAM_RANGE_BY_TIME,

    // ---- Storage engine characteristics ----
    ATOMIC_UPSERT,
    BINARY_UUID_KEYS,
    /** Backend supports >1 Grim instance writing concurrently — SQLite does not. */
    MULTI_WRITER,
    /** Backend exposes a {@link ac.grim.grimac.api.storage.instance.ServerOwnershipAdapter}. */
    OWNERSHIP_LEASE
}
