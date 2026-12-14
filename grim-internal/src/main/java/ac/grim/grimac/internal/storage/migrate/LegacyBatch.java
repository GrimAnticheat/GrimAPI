package ac.grim.grimac.internal.storage.migrate;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.UUID;

/**
 * An import window is read in (player, time, ID) order. Preserve the expected
 * session assignment and original labels even when multiple labels resolve
 * to the same protocol number or canonical check. Recompute from the locked
 * source and the actual destination session IDs before removing old tables.
 */
final class LegacyBatch {
    private final MessageDigest digest;
    private final ByteBuffer fixed = ByteBuffer.allocate(24);

    LegacyBatch() {
        try {
            digest = MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException impossible) {
            throw new AssertionError(impossible);
        }
    }

    void add(long legacyId, UUID session, String check, String client) {
        fixed.clear();
        fixed.putLong(legacyId).putLong(session.getMostSignificantBits()).putLong(session.getLeastSignificantBits());
        digest.update(fixed.array());
        label(check);
        label(client);
    }

    private void label(String value) {
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        fixed.putInt(0, bytes.length);
        digest.update(fixed.array(), 0, Integer.BYTES);
        digest.update(bytes);
    }

    String finish() {
        return HexFormat.of().formatHex(digest.digest());
    }

    record Receipt(long highId, String digest) {}
}
