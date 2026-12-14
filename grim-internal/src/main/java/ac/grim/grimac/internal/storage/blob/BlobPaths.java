package ac.grim.grimac.internal.storage.blob;

import org.jetbrains.annotations.NotNull;

/**
 * Shared path/key/prefix validation for {@code BlobStore} implementations and
 * wrappers so neither depends on the other.
 */
final class BlobPaths {

    static final String TEMP_PREFIX = ".blob-";
    static final String TEMP_SUFFIX = ".tmp";

    private BlobPaths() {}

    static void validateRelativePath(@NotNull String path, @NotNull String label) {
        if (path.isEmpty()) throw new IllegalArgumentException(label + " must not be empty");
        if (path.indexOf('\0') >= 0 || path.indexOf('\\') >= 0) {
            throw new IllegalArgumentException(label + " contains illegal characters: " + path);
        }
        if (path.startsWith("/") || path.endsWith("/")) {
            throw new IllegalArgumentException(label + " must not start or end with '/': " + path);
        }
        int start = 0;
        while (start <= path.length()) {
            int slash = path.indexOf('/', start);
            int end = slash < 0 ? path.length() : slash;
            String seg = path.substring(start, end);
            if (seg.isEmpty() || ".".equals(seg) || "..".equals(seg)) {
                throw new IllegalArgumentException(label + " contains invalid path segment: " + path);
            }
            if (isTempName(seg)) {
                throw new IllegalArgumentException(label + " uses reserved temp filename pattern: " + path);
            }
            if (slash < 0) break;
            start = slash + 1;
        }
    }

    static void validatePrefix(@NotNull String prefix) {
        if (prefix.isEmpty()) return;
        if (prefix.indexOf('\0') >= 0 || prefix.indexOf('\\') >= 0 || prefix.startsWith("/")) {
            throw new IllegalArgumentException("prefix contains illegal characters: " + prefix);
        }
        int start = 0;
        while (start < prefix.length()) {
            int slash = prefix.indexOf('/', start);
            int end = slash < 0 ? prefix.length() : slash;
            String seg = prefix.substring(start, end);
            if (seg.isEmpty() || ".".equals(seg) || "..".equals(seg)) {
                throw new IllegalArgumentException("prefix contains invalid path segment: " + prefix);
            }
            if (slash < 0) break;
            start = slash + 1;
        }
    }

    static boolean isTempName(@NotNull String name) {
        return name.startsWith(TEMP_PREFIX) && name.endsWith(TEMP_SUFFIX);
    }
}
