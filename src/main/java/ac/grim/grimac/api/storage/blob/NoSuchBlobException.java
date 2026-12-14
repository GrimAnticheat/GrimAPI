package ac.grim.grimac.api.storage.blob;

import org.jetbrains.annotations.ApiStatus;
import org.jetbrains.annotations.NotNull;

import java.io.IOException;

/**
 * Thrown by {@link BlobStore#get(BlobRef)} and {@link BlobStore#size(BlobRef)}
 * when the requested blob does not exist.
 */
@ApiStatus.Experimental
public class NoSuchBlobException extends IOException {

    public NoSuchBlobException(@NotNull BlobRef ref) {
        super("blob not found: " + ref);
    }
}
