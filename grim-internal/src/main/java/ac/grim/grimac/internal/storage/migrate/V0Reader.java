package ac.grim.grimac.internal.storage.migrate;

import ac.grim.grimac.internal.storage.util.UuidCodec;
import org.jetbrains.annotations.ApiStatus;
import org.jetbrains.annotations.Nullable;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * Streams legacy v0 ({@code grim_history_*}) tables in order of
 * {@code (player_uuid, created_at)} so the session reconstructor can bucket by
 * time-gap without loading the whole dataset into memory.
 * <p>
 * JDBC-source-agnostic — the caller supplies any URL. The legacy plugin wrote
 * the same {@code grim_history_*} schema through three dialects (SQLite,
 * MySQL, PostgreSQL); the SQL in this class sticks to the portable subset
 * that all three parse identically.
 */
@ApiStatus.Internal
public final class V0Reader {

    private final String jdbcUrl;
    private final @Nullable String username;
    private final @Nullable String password;

    public V0Reader(String jdbcUrl) {
        this(jdbcUrl, null, null);
    }

    public V0Reader(String jdbcUrl, @Nullable String username, @Nullable String password) {
        this.jdbcUrl = jdbcUrl;
        this.username = username;
        this.password = password;
    }

    Connection open() throws SQLException {
        if (username == null && password == null) return DriverManager.getConnection(jdbcUrl);
        return DriverManager.getConnection(jdbcUrl, username, password);
    }

    /**
     * True iff the legacy v0 database can be opened and contains the expected
     * {@code grim_history_violations} table. Uses portable JDBC metadata so
     * MySQL/Postgres case-folding and SQLite's case-sensitive identifiers both
     * match.
     */
    public boolean isLegacyStorePresent() throws SQLException {
        try (Connection c = open()) {
            DatabaseMetaData md = c.getMetaData();
            try (ResultSet rs = md.getTables(c.getCatalog(), c.getSchema(), "%", new String[]{"TABLE"})) {
                while (rs.next()) {
                    if ("grim_history_violations".equalsIgnoreCase(rs.getString("TABLE_NAME"))) return true;
                }
                return false;
            }
        }
    }

    public Map<Integer, String> loadLookup(String table, String stringColumn) throws SQLException {
        Map<Integer, String> out = new LinkedHashMap<>();
        try (Connection c = open();
             PreparedStatement ps = c.prepareStatement("SELECT id, " + stringColumn + " FROM " + table);
             ResultSet rs = ps.executeQuery()) {
            while (rs.next()) out.put(rs.getInt(1), rs.getString(2));
        }
        return out;
    }

    /** Bind resumable checkpoints to a source, without persisting its JDBC URL or credentials. */
    UUID sourceId() throws SQLException {
        try (Connection c = open(); Statement query = c.createStatement();
             ResultSet rs = query.executeQuery("SELECT id, uuid, created_at FROM grim_history_violations ORDER BY id LIMIT 1")) {
            String anchor = rs.next() ? rs.getLong(1) + "/" + parseLegacyUuid(rs.getBytes(2)) + "/" + rs.getLong(3) : "";
            String location = jdbcUrl.split("[?]", 2)[0] + "#" + anchor;
            return UUID.nameUUIDFromBytes(location.getBytes(StandardCharsets.UTF_8));
        }
    }

    record Window(long highId, long rows) {}

    Window window(long completedId) throws SQLException {
        try (Connection c = open();
             PreparedStatement ps = c.prepareStatement(
                     "SELECT COALESCE(MAX(id), 0), COUNT(*) FROM grim_history_violations WHERE id > ?")) {
            ps.setLong(1, completedId);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return new Window(rs.getLong(1), rs.getLong(2));
            }
        }
    }

    /** The ID window is fixed for the import. Seek by the full session reconstruction order within it. */
    List<V0Violation> readChunk(long completedId, long highId, @Nullable V0Violation after, int limit)
            throws SQLException {
        String seek = after == null ? "" : " AND (uuid > ? OR (uuid = ? AND "
                + "(created_at > ? OR (created_at = ? AND id > ?))))";
        List<V0Violation> out = new ArrayList<>(limit);
        try (Connection c = open();
             PreparedStatement ps = c.prepareStatement(
                     "SELECT id, server_id, uuid, check_name_id, v.verbose, vl, created_at, "
                             + "grim_version_id, client_brand_id, client_version_id, server_version_id "
                             + "FROM grim_history_violations v WHERE id > ? AND id <= ?" + seek
                             + " ORDER BY uuid ASC, created_at ASC, id ASC LIMIT ?")) {
            ps.setLong(1, completedId);
            ps.setLong(2, highId);
            int i = 3;
            if (after != null) {
                byte[] uuid = UuidCodec.toBytes(after.playerUuid());
                ps.setBytes(i++, uuid);
                ps.setBytes(i++, uuid);
                ps.setLong(i++, after.createdAtEpochMs());
                ps.setLong(i++, after.createdAtEpochMs());
                ps.setLong(i++, after.legacyId());
            }
            ps.setInt(i, limit);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) out.add(mapRow(rs));
            }
        }
        return out;
    }

    static V0Violation mapRow(ResultSet rs) throws SQLException {
        long id = rs.getLong(1);
        int serverId = rs.getInt(2);
        UUID player = parseLegacyUuid(rs.getBytes(3));
        int checkId = rs.getInt(4);
        String verbose = rs.getString(5);
        double vl = rs.getDouble(6);
        long createdAt = rs.getLong(7);
        int grimV = rs.getInt(8);
        int brandId = rs.getInt(9);
        int clientV = rs.getInt(10);
        int serverV = rs.getInt(11);
        return new V0Violation(id, player, serverId, checkId, grimV, brandId, clientV, serverV, vl, createdAt, verbose);
    }

    private static UUID parseLegacyUuid(byte[] bytes) {
        if (bytes == null || bytes.length != 16) {
            throw new IllegalStateException("v0 uuid bytes must be 16, got " + (bytes == null ? -1 : bytes.length));
        }
        java.nio.ByteBuffer bb = java.nio.ByteBuffer.wrap(bytes);
        return new UUID(bb.getLong(), bb.getLong());
    }

    public record V0Violation(
            long legacyId,
            UUID playerUuid,
            int serverId,
            int checkNameId,
            int grimVersionId,
            int clientBrandId,
            int clientVersionId,
            int serverVersionId,
            double vl,
            long createdAtEpochMs,
            String verbose) {}
}
