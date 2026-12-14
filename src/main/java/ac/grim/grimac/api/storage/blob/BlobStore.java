package ac.grim.grimac.api.storage.blob;

import org.jetbrains.annotations.ApiStatus;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.Map;
import java.util.stream.Stream;

/**
 * Streaming blob storage SPI. {@link #put} streams without buffering entire
 * payloads in memory; {@link #get} returns a stream the caller closes. Missing
 * keys throw {@link NoSuchBlobException} from {@link #get} / {@link #size} and
 * return {@code false} from {@link #has}.
 *
 * <p>Two producer modes:
 * <ul>
 *   <li>{@link #put(String, InputStream, BlobPutOptions)} — caller supplies the
 *       full stream up front; backend reads until EOF.</li>
 *   <li>{@link #put(String, OutputStreamConsumer, BlobPutOptions)} — streaming
 *       producer writes incrementally; backend finalises atomically on return
 *       and MUST abort/discard partial data on throw.</li>
 * </ul>
 */
@ApiStatus.Experimental
public interface BlobStore {

    /** Stable backend id stamped into {@link BlobRef}s produced by this store. */
    @NotNull String backendId();

    @NotNull BlobRef put(@NotNull String namespace, @NotNull InputStream in, @NotNull BlobPutOptions opts)
            throws IOException;

    /**
     * Writes a blob at a deterministic key inside {@code namespace}. Backends
     * publish either the complete blob or the pre-existing blob at that key;
     * partial writes must not become visible.
     */
    default @NotNull BlobRef put(
            @NotNull String namespace,
            @NotNull String key,
            @NotNull InputStream in,
            @NotNull BlobPutOptions opts) throws IOException {
        throw new UnsupportedOperationException("deterministic blob keys are not supported by this backend");
    }

    /**
     * Streaming-producer overload. If {@code producer} throws, the backend MUST
     * abort the in-flight upload so no partial blob becomes visible, then
     * propagate the failure.
     */
    @NotNull BlobRef put(@NotNull String namespace, @NotNull OutputStreamConsumer producer, @NotNull BlobPutOptions opts)
            throws IOException;

    default @NotNull BlobRef put(
            @NotNull String namespace,
            @NotNull String key,
            @NotNull OutputStreamConsumer producer,
            @NotNull BlobPutOptions opts) throws IOException {
        throw new UnsupportedOperationException("deterministic blob keys are not supported by this backend");
    }

    @NotNull InputStream get(@NotNull BlobRef ref) throws IOException;

    default @NotNull InputStream get(@NotNull String namespace, @NotNull String key) throws IOException {
        return get(new BlobRef(backendId(), namespace + "/" + key, -1L, null));
    }

    long size(@NotNull BlobRef ref) throws IOException;

    default long size(@NotNull String namespace, @NotNull String key) throws IOException {
        return size(new BlobRef(backendId(), namespace + "/" + key, -1L, null));
    }

    boolean has(@NotNull BlobRef ref) throws IOException;

    default boolean has(@NotNull String namespace, @NotNull String key) throws IOException {
        return has(new BlobRef(backendId(), namespace + "/" + key, -1L, null));
    }

    void delete(@NotNull BlobRef ref) throws IOException;

    default void delete(@NotNull String namespace, @NotNull String key) throws IOException {
        delete(new BlobRef(backendId(), namespace + "/" + key, -1L, null));
    }

    /**
     * Lists blobs under {@code namespace} whose relative key starts with
     * {@code prefix}. Caller MUST close the returned stream.
     */
    @NotNull Stream<BlobRef> list(@NotNull String namespace, @NotNull String prefix) throws IOException;

    @FunctionalInterface
    interface OutputStreamConsumer {
        /**
         * Writes the blob's bytes to {@code out}. Closing {@code out} (for example
         * via a try-with-resources wrapper stream) flushes without closing the
         * underlying target; the backend handles finalisation.
         */
        void writeTo(@NotNull OutputStream out) throws IOException;
    }

    record BlobPutOptions(
            @Nullable String contentType,
            long sizeHintBytes,
            @Nullable Map<String, String> metadata) {

        public BlobPutOptions {
            if (metadata != null) metadata = Map.copyOf(metadata);
        }

        public static final BlobPutOptions EMPTY = new BlobPutOptions(null, -1L, null);
    }
}
