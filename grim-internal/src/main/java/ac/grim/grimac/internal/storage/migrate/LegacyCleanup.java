package ac.grim.grimac.internal.storage.migrate;

import ac.grim.grimac.api.storage.backend.Backend;
import ac.grim.grimac.api.storage.backend.BackendException;
import ac.grim.grimac.api.storage.model.VerboseFormat;
import ac.grim.grimac.internal.storage.backend.sqlite.v2.SqliteBackend;
import ac.grim.grimac.internal.storage.checks.StableKeyMapping;
import ac.grim.grimac.internal.storage.core.WriteGuard;
import ac.grim.grimac.internal.storage.util.UuidCodec;
import ac.grim.grimac.internal.storage.util.UuidV7;

import javax.sql.DataSource;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;

/** Final pass for an explicitly destructive v0 import into the local SQLite store. */
final class LegacyCleanup {
    private static final String[] TABLES = {
            "grim_history_violations", "grim_history_check_names", "grim_history_servers",
            "grim_history_versions", "grim_history_client_brands",
            "grim_history_client_versions", "grim_history_server_versions"
    };
    private static final String SELECT_SOURCE = """
            SELECT v.id, v.server_id, v.uuid, v.check_name_id, v.verbose, v.vl, v.created_at,
                   v.grim_version_id, v.client_brand_id, v.client_version_id, v.server_version_id,
                   names.check_name_string, servers.server_name, versions.grim_version_string,
                   brands.client_brand_string, clients.client_version_string, builds.server_version_string
              FROM grim_history_violations v
              LEFT JOIN grim_history_check_names names ON names.id = v.check_name_id
              LEFT JOIN grim_history_servers servers ON servers.id = v.server_id
              LEFT JOIN grim_history_versions versions ON versions.id = v.grim_version_id
              LEFT JOIN grim_history_client_brands brands ON brands.id = v.client_brand_id
              LEFT JOIN grim_history_client_versions clients ON clients.id = v.client_version_id
              LEFT JOIN grim_history_server_versions builds ON builds.id = v.server_version_id
             WHERE v.id > ? AND v.id <= ?
             ORDER BY v.uuid, v.created_at, v.id
            """;
    private static final String SELECT_TARGET = """
            SELECT v.player_uuid, v.occurred_at, v.vl, v.verbose, v.verbose_format, c.stable_key,
                   v.session_id, s.server_name, s.grim_version, s.client_brand, s.client_version_pvn,
                   s.server_version, s.started_at, s.last_activity
              FROM grim_violations v
              JOIN grim_sessions s ON s.session_id = v.session_id AND s.player_uuid = v.player_uuid
              JOIN grim_players p ON p.uuid = v.player_uuid
              JOIN grim_checks c ON c.check_id = v.check_id
             WHERE v.id = ?
            """;

    private LegacyCleanup() {}

    static long verifyAndDrop(V0Reader reader, Backend target, SessionReconstructor.ClientVersionResolver resolver,
                              List<LegacyBatch.Receipt> receipts) throws BackendException {
        if (!(target instanceof SqliteBackend)) throw new BackendException("Legacy cleanup requires a local SQLite target");
        DataSource sqlite = target.unwrap(DataSource.class).orElseThrow();
        try (Connection source = reader.open(); Statement lock = source.createStatement()) {
            String product = source.getMetaData().getDatabaseProductName();
            boolean mysql = product.equals("MySQL") || product.equals("MariaDB");
            if (mysql) {
                // MySQL requires aliases used in a locked SELECT to be named explicitly.
                lock.execute("LOCK TABLES " + String.join(" WRITE, ", TABLES) + " WRITE, "
                        + "grim_history_violations AS v READ, grim_history_check_names AS names READ, "
                        + "grim_history_servers AS servers READ, grim_history_versions AS versions READ, "
                        + "grim_history_client_brands AS brands READ, grim_history_client_versions AS clients READ, "
                        + "grim_history_server_versions AS builds READ");
            } else {
                source.setAutoCommit(false);
                if (product.equals("SQLite")) {
                    // Reserve the writer before reading, even in WAL mode. No row is modified.
                    lock.executeUpdate("UPDATE grim_history_violations SET id = id WHERE 0 = 1");
                } else if (product.equals("PostgreSQL")) {
                    lock.execute("LOCK TABLE " + String.join(", ", TABLES) + " IN ACCESS EXCLUSIVE MODE");
                } else {
                    throw new BackendException("Cannot lock legacy tables on " + product);
                }
            }

            // Hold the datastore's exclusive SQLite connection through source cleanup.
            // A prior completion marker alone never authorizes deletion.
            try (Connection destination = sqlite.getConnection()) {
                long verified = verifyRows(source, destination, resolver, receipts);
                WriteGuard.verify();
                if (product.equals("SQLite")) {
                    for (String table : TABLES) lock.executeUpdate("DROP TABLE " + table);
                } else {
                    // MySQL DDL implicitly commits. Submit the complete set in one statement.
                    lock.executeUpdate("DROP TABLE " + String.join(", ", TABLES));
                }
                if (!mysql) {
                    WriteGuard.verify();
                    source.commit();
                }
                return verified;
            } catch (SQLException | RuntimeException | BackendException failure) {
                if (!mysql) {
                    try { source.rollback(); }
                    catch (SQLException rollback) { failure.addSuppressed(rollback); }
                }
                throw failure;
            }
            // The dedicated MySQL connection releases its table locks on close.
        } catch (SQLException e) {
            throw new BackendException("Could not verify or remove the legacy tables", e);
        }
    }

    private static long verifyRows(Connection source, Connection destination,
                                   SessionReconstructor.ClientVersionResolver resolver,
                                   List<LegacyBatch.Receipt> receipts) throws SQLException, BackendException {
        long verified = 0;
        long lastId = 0;
        try (PreparedStatement query = source.prepareStatement(SELECT_SOURCE);
             PreparedStatement lookup = destination.prepareStatement(SELECT_TARGET)) {
            query.setFetchSize(1000);
            for (LegacyBatch.Receipt receipt : receipts) {
                LegacyBatch batch = new LegacyBatch();
                query.setLong(1, lastId);
                query.setLong(2, receipt.highId());
                try (ResultSet rows = query.executeQuery()) {
                    while (rows.next()) {
                        WriteGuard.verify();
                        verifyRow(rows, lookup, resolver, batch);
                        verified++;
                    }
                }
                if (!batch.finish().equals(receipt.digest())) {
                    throw new BackendException("Legacy session membership or check and client labels changed. Source retained.");
                }
                lastId = receipt.highId();
            }
        }
        try (Statement count = source.createStatement();
             ResultSet rows = count.executeQuery("SELECT count(*) FROM grim_history_violations")) {
            if (!rows.next() || rows.getLong(1) != verified) {
                throw new BackendException("Legacy row count changed. Source retained.");
            }
        }
        return verified;
    }

    private static void verifyRow(ResultSet rows, PreparedStatement lookup,
                                  SessionReconstructor.ClientVersionResolver resolver, LegacyBatch batch)
            throws SQLException, BackendException {
        V0Reader.V0Violation row = V0Reader.mapRow(rows);
        String name = rows.getString(12);
        String client = rows.getString(16);
        if (name == null || client == null) {
            throw new BackendException("Missing legacy lookup for violation " + row.legacyId());
        }
        String stableKey = StableKeyMapping.stableKeyFor(name).orElseGet(() -> StableKeyMapping.legacyFallback(name));
        String verbose = SessionReconstructor.sanitizeVerbose(row.verbose());
        lookup.setBytes(1, UuidCodec.toBytes(UuidV7.fromTimestampMs(row.createdAtEpochMs(), row.legacyId())));
        try (ResultSet stored = lookup.executeQuery()) {
            if (!stored.next() || !Arrays.equals(stored.getBytes(1), UuidCodec.toBytes(row.playerUuid()))
                    || stored.getLong(2) != row.createdAtEpochMs() || stored.getDouble(3) != row.vl()
                    || !Arrays.equals(stored.getBytes(4), verbose == null ? null : verbose.getBytes(StandardCharsets.UTF_8))
                    || stored.getInt(5) != VerboseFormat.TEXT.ordinal() || !stableKey.equals(stored.getString(6))
                    || !Objects.equals(stored.getString(8), rows.getString(13))
                    || !Objects.equals(stored.getString(9), rows.getString(14))
                    || !Objects.equals(stored.getString(10), rows.getString(15))
                    || stored.getInt(11) != resolver.resolve(client)
                    || !Objects.equals(stored.getString(12), rows.getString(17))
                    || stored.getLong(13) > row.createdAtEpochMs() || stored.getLong(14) < row.createdAtEpochMs()) {
                throw new BackendException("Legacy violation " + row.legacyId() + " did not verify. Source retained.");
            }
            batch.add(row.legacyId(), UuidCodec.fromBytes(stored.getBytes(7)), name, client);
        }
    }
}
