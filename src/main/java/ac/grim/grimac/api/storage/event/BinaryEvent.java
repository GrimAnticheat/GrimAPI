package ac.grim.grimac.api.storage.event;

import org.jetbrains.annotations.ApiStatus;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Mutable write-path ring slot for a generic binary {@code EventStream}
 * registered via {@code ExtensionStoreHandle#registerBinaryStream(String)}.
 * If {@link #id()} is left unset, a strictly monotonic UUIDv7 is minted on
 * conversion.
 */
@ApiStatus.Experimental
public final class BinaryEvent {

    private static final Object ID_LOCK = new Object();
    private static long lastMs = -1L;
    private static int seq = 0;

    private @Nullable UUID id;
    private @Nullable String partitionKey;
    private long occurredEpochMs;
    private byte @Nullable [] payload;

    public @Nullable UUID id() { return id; }
    public @NotNull BinaryEvent id(@Nullable UUID v) { this.id = v; return this; }

    public @Nullable String partitionKey() { return partitionKey; }
    public @NotNull BinaryEvent partitionKey(@NotNull String v) { this.partitionKey = v; return this; }

    public long occurredEpochMs() { return occurredEpochMs; }
    public @NotNull BinaryEvent occurredEpochMs(long v) { this.occurredEpochMs = v; return this; }

    public byte @Nullable [] payload() { return payload; }
    public @NotNull BinaryEvent payload(byte @Nullable [] v) { this.payload = v; return this; }

    public void reset() {
        id = null;
        partitionKey = null;
        occurredEpochMs = 0L;
        payload = null;
    }

    /**
     * Generates a strictly monotonic RFC 9562 UUIDv7. Within a millisecond,
     * increments a 12-bit sequence counter; on 12-bit overflow advances the
     * logical timestamp by 1 ms so consecutive IDs never move backwards.
     */
    public static @NotNull UUID nextId() {
        long ms;
        int s;
        synchronized (ID_LOCK) {
            long now = System.currentTimeMillis();
            if (now > lastMs) {
                lastMs = now;
                seq = 0;
            } else {
                seq++;
                if (seq > 0x0FFF) {
                    lastMs++;
                    seq = 0;
                }
            }
            ms = lastMs;
            s = seq;
        }
        long msb = ((ms & 0xFFFF_FFFF_FFFFL) << 16) | 0x7000L | (s & 0x0FFFL);
        long lsb = (ThreadLocalRandom.current().nextLong() & 0x3FFF_FFFF_FFFF_FFFFL) | 0x8000_0000_0000_0000L;
        return new UUID(msb, lsb);
    }
}
