package ac.grim.grimac.api.storage.registry;

import org.jetbrains.annotations.ApiStatus;
import org.jetbrains.annotations.NotNull;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;

/**
 * Namespaced identifier for a registered store. Combines an extension/owner
 * namespace with a local name; rendered as {@code "<namespace>:<name>"}.
 * <p>
 * Builtin Grim stores use the {@code "grim"} namespace
 * (e.g. {@code grim:grim_violations}); extensions use their declared id.
 */
@ApiStatus.Experimental
public record StoreId(@NotNull String namespace, @NotNull String name) {

    public static final String GRIM_NAMESPACE = "grim";
    private static final int MAX_PHYSICAL_LEN = 44;

    public StoreId {
        if (namespace == null || namespace.isEmpty()) throw new IllegalArgumentException("namespace");
        if (name == null || name.isEmpty()) throw new IllegalArgumentException("name");
        if (!isLegal(namespace)) throw new IllegalArgumentException("namespace not [a-zA-Z0-9_-]: " + namespace);
        if (!isLegal(name)) throw new IllegalArgumentException("name not [a-zA-Z0-9_-]: " + name);
    }

    public static @NotNull StoreId grim(@NotNull String name) {
        return new StoreId(GRIM_NAMESPACE, name);
    }

    public boolean isBuiltin() {
        return GRIM_NAMESPACE.equals(namespace);
    }

    public @NotNull String qualified() {
        return namespace + ":" + name;
    }

    /**
     * Collision-free physical table / collection / key-prefix name.
     * Builtin Grim stores preserve {@link #name()} verbatim so existing
     * schemas stay unchanged; extension stores derive a bijective lowercase
     * {@code [a-z0-9_]} identifier from both {@link #namespace()} and
     * {@link #name()} (capped at 44 chars with a SHA-256 suffix so derived
     * SQL index names stay under Postgres's 63-char and MySQL's 64-char
     * limits) so two extensions using the same local name can never collide.
     */
    public @NotNull String physicalName() {
        if (isBuiltin()) return name;
        String encoded = "ext_" + escapeSegment(namespace) + "__" + escapeSegment(name);
        return boundedIdentifier(encoded, qualified(), MAX_PHYSICAL_LEN);
    }

    /**
     * Bounds an identifier to {@code maxLen} characters using a deterministic
     * 12-hex SHA-256 suffix whenever {@code candidate} exceeds {@code maxLen},
     * preventing silent truncation collisions on Postgres (63) or error 1059
     * on MySQL (64).
     */
    public static @NotNull String boundedIdentifier(@NotNull String candidate, int maxLen) {
        return boundedIdentifier(candidate, candidate, maxLen);
    }

    private static @NotNull String boundedIdentifier(@NotNull String candidate, @NotNull String hashInput, int maxLen) {
        if (candidate.length() <= maxLen) return candidate;
        String hash = shortHash(hashInput);
        if (maxLen <= hash.length() + 1) {
            throw new IllegalArgumentException("maxLen too small for hashed identifier: " + maxLen);
        }
        return candidate.substring(0, maxLen - 1 - hash.length()) + "_" + hash;
    }

    @Override
    public String toString() {
        return qualified();
    }

    static boolean isLegal(String s) {
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            if (!((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')
                    || c == '_' || c == '-')) {
                return false;
            }
        }
        return true;
    }

    /** Bijective lowercase {@code [a-z0-9_]} encoding of a legal segment (safe on case-insensitive filesystems and SQL). */
    public static @NotNull String escapeSegment(@NotNull String s) {
        StringBuilder sb = new StringBuilder(s.length() + 4);
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            if (c == '_') sb.append("_u");
            else if (c == '-') sb.append("_d");
            else if (c >= 'A' && c <= 'Z') sb.append("_c").append((char) (c + ('a' - 'A')));
            else sb.append(c);
        }
        return sb.toString();
    }

    private static @NotNull String shortHash(@NotNull String input) {
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256")
                    .digest(input.getBytes(StandardCharsets.UTF_8));
            char[] hex = new char[12];
            char[] digits = "0123456789abcdef".toCharArray();
            for (int i = 0; i < 6; i++) {
                hex[i * 2] = digits[(digest[i] >>> 4) & 0x0F];
                hex[i * 2 + 1] = digits[digest[i] & 0x0F];
            }
            return new String(hex);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
    }
}
