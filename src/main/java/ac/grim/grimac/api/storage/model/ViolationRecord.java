package ac.grim.grimac.api.storage.model;

import ac.grim.grimac.api.storage.codec.Id;
import ac.grim.grimac.api.storage.codec.Name;
import ac.grim.grimac.api.storage.codec.Nullable;
import ac.grim.grimac.api.storage.codec.Partition;
import ac.grim.grimac.api.storage.codec.Persistent;
import ac.grim.grimac.api.storage.codec.Timestamp;
import ac.grim.grimac.api.storage.codec.Value;
import org.jetbrains.annotations.ApiStatus;

import java.nio.charset.StandardCharsets;
import java.util.UUID;

/**
 * Immutable read-side violation row. The {@code id} is a UUIDv7 generated on
 * the write path; its timestamp prefix gives storage engines a sortable,
 * globally unique tie-breaker while {@code occurredEpochMs} remains the event
 * time used for history ordering.
 */
@ApiStatus.Experimental
@Persistent
public record ViolationRecord(
        @Id                                                    UUID id,
        @Partition                                             UUID sessionId,
        @Partition                                             UUID playerUuid,
        @Partition                                             int checkId,
        @Value                                                 double vl,
        @Timestamp @Name("occurred_at")                        long occurredEpochMs,
        @Value @Name("verbose") @Nullable                      byte[] verboseData,
        @Value @Name("verbose_format")                         VerboseFormat verboseFormat) {

    public ViolationRecord {
        if (id == null) throw new IllegalArgumentException("id");
        if (sessionId == null) throw new IllegalArgumentException("sessionId");
        if (playerUuid == null) throw new IllegalArgumentException("playerUuid");
        if (verboseFormat == null) verboseFormat = VerboseFormat.TEXT;
    }

    public ViolationRecord(
            UUID id,
            UUID sessionId,
            UUID playerUuid,
            int checkId,
            double vl,
            long occurredEpochMs,
            byte[] verboseData) {
        this(id, sessionId, playerUuid, checkId, vl, occurredEpochMs, verboseData, VerboseFormat.TEXT);
    }

    /** Convenience factory encoding UTF-8 text verbose into {@link VerboseFormat#TEXT}. */
    public static ViolationRecord withTextVerbose(
            UUID id,
            UUID sessionId,
            UUID playerUuid,
            int checkId,
            double vl,
            long occurredEpochMs,
            @org.jetbrains.annotations.Nullable String verbose) {
        return new ViolationRecord(id, sessionId, playerUuid, checkId, vl, occurredEpochMs,
                verbose == null ? null : verbose.getBytes(StandardCharsets.UTF_8),
                VerboseFormat.TEXT);
    }

    /**
     * UTF-8 convenience accessor for {@link VerboseFormat#TEXT} rows. Returns
     * {@code null} when no verbose payload was recorded; throws on binary
     * formats that must be rendered through {@code VerboseFormatter}.
     */
    public @org.jetbrains.annotations.Nullable String verbose() {
        if (verboseData == null) return null;
        if (verboseFormat != VerboseFormat.TEXT) {
            throw new IllegalStateException(
                    "verbose() is only valid for VerboseFormat.TEXT rows (got " + verboseFormat + ")");
        }
        return new String(verboseData, StandardCharsets.UTF_8);
    }
}
