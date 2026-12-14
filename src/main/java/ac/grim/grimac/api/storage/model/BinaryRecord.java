package ac.grim.grimac.api.storage.model;

import ac.grim.grimac.api.storage.codec.Id;
import ac.grim.grimac.api.storage.codec.Name;
import ac.grim.grimac.api.storage.codec.Nullable;
import ac.grim.grimac.api.storage.codec.Partition;
import ac.grim.grimac.api.storage.codec.Persistent;
import ac.grim.grimac.api.storage.codec.Timestamp;
import ac.grim.grimac.api.storage.codec.Value;
import org.jetbrains.annotations.ApiStatus;

import java.util.UUID;

/**
 * Immutable read-side row for an extension's generic binary {@code EventStream}
 * registered via {@code ExtensionStoreHandle#registerBinaryStream(String)}.
 * Carries a stable UUIDv7 {@code id} so SQL primary keys and cursor pagination
 * tie-break deterministically when multiple events share the same timestamp.
 */
@ApiStatus.Experimental
@Persistent
public record BinaryRecord(
        @Id                                  UUID id,
        @Partition @Name("partition_key")    String partitionKey,
        @Timestamp @Name("occurred_at")      long occurredEpochMs,
        @Value @Nullable                     byte[] payload) {

    public BinaryRecord {
        if (id == null) throw new IllegalArgumentException("id");
        if (partitionKey == null) throw new IllegalArgumentException("partitionKey");
    }
}
