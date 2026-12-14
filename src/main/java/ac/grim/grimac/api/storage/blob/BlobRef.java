package ac.grim.grimac.api.storage.blob;

import org.jetbrains.annotations.ApiStatus;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

/**
 * Immutable reference to a blob persisted in a {@link BlobStore}.
 */
@ApiStatus.Experimental
public record BlobRef(
        @NotNull String backendId,
        @NotNull String key,
        long sizeBytes,
        @Nullable String contentType) {

    public BlobRef {
        if (backendId == null) throw new IllegalArgumentException("backendId");
        if (key == null) throw new IllegalArgumentException("key");
    }
}
