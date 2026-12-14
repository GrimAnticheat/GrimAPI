package ac.grim.grimac.api.storage.codec;

import org.jetbrains.annotations.ApiStatus;
import org.jetbrains.annotations.NotNull;

import java.util.List;

/**
 * Codec registry / factory. Looks up or generates a {@link Codec} for a
 * {@link Persistent} record class, and provides built-in scalar codecs for
 * {@link ac.grim.grimac.api.storage.kind.KeyValueScoped} value types.
 * Thread-safe; results cached forever inside the installed {@link Provider}.
 */
@ApiStatus.Experimental
public final class Codecs {

    private static final Provider THROWING_DEFAULT = new Provider() {
        @Override
        public <R> @NotNull Codec<R> create(@NotNull Class<R> recordType) {
            throw new UnsupportedOperationException(
                "no codec provider installed yet; grim-internal must be on the classpath, "
                    + "or call Codecs.install() at startup");
        }
    };

    private static final Codec<byte[]> OPAQUE_BYTES = scalarCodec(byte[].class);
    private static final Codec<String> UTF8_STRING = scalarCodec(String.class);

    private static volatile Provider provider = THROWING_DEFAULT;
    private static volatile boolean bootstrapTried = false;

    private Codecs() {}

    /** Look up or generate the codec for a persistent record class. */
    public static <R> @NotNull Codec<R> of(@NotNull Class<R> recordType) {
        Provider p = provider;
        if (p == THROWING_DEFAULT && !bootstrapTried) {
            tryBootstrapFromInternal();
            p = provider;
        }
        return p.create(recordType);
    }

    /** Scalar codec marker for opaque {@code byte[]} values in {@code KeyValueScoped} stores. */
    public static @NotNull Codec<byte[]> opaqueBytes() {
        return OPAQUE_BYTES;
    }

    /** Scalar codec marker for UTF-8 {@code String} values in {@code KeyValueScoped} stores. */
    public static @NotNull Codec<String> utf8String() {
        return UTF8_STRING;
    }

    /** Install the provider. Called by {@code grim-internal} at startup; idempotent. */
    public static void install(@NotNull Provider p) {
        provider = p;
        bootstrapTried = true;
    }

    /** Whether a non-default provider has been installed (introspection only). */
    public static boolean isInstalled() {
        return provider != THROWING_DEFAULT;
    }

    private static <T> @NotNull Codec<T> scalarCodec(@NotNull Class<T> type) {
        EncodeShape shape = new EncodeShape(
                "value", null, List.of(), List.of(),
                List.of(new EncodeShape.FieldDef("value", type, FieldKind.VALUE,
                        false, 0, MergeMode.OVERWRITE, 0L)),
                1);
        return new Codec<>() {
            @Override public @NotNull Class<T> recordType() { return type; }
            @Override public @NotNull EncodeShape shape() { return shape; }
            @Override public int version() { return 1; }
            @Override public Object indexField(@NotNull T record, @NotNull String fieldName) {
                throw new UnsupportedOperationException(
                        "scalar codec for " + type.getSimpleName() + " has no introspectable fields");
            }
        };
    }

    private static synchronized void tryBootstrapFromInternal() {
        if (bootstrapTried) return;
        bootstrapTried = true;
        try {
            Class<?> factory = Class.forName(
                "ac.grim.grimac.internal.storage.codec.MethodHandleCodecFactory");
            factory.getMethod("installAsDefaultProvider").invoke(null);
        } catch (ClassNotFoundException | NoSuchMethodException ignored) {
            // grim-internal not on classpath, or factory shape changed.
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException(
                "failed to lazy-bootstrap MethodHandleCodecFactory; install() it explicitly", e);
        }
    }

    /** SPI for the actual generator implementation. */
    public interface Provider {
        <R> @NotNull Codec<R> create(@NotNull Class<R> recordType);
    }
}
