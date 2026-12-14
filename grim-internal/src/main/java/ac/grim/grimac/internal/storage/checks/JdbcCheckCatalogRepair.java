package ac.grim.grimac.internal.storage.checks;

import ac.grim.grimac.api.storage.check.CheckCatalogRepairResult;
import ac.grim.grimac.internal.storage.backend.sql.v2.SqlTransaction;
import org.jetbrains.annotations.ApiStatus;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.Map;

@ApiStatus.Internal
public final class JdbcCheckCatalogRepair {

    public static final String STUB_VERSION = "0.0.0-stub";

    private JdbcCheckCatalogRepair() {}

    public static @NotNull CheckCatalogRepairResult run(
            @NotNull JdbcCheckCatalogPersistence.ConnectionFactory connections,
            @NotNull String checksTable,
            @NotNull String violationsTable,
            @NotNull Map<Integer, Integer> legacyToCatalogCheckIds,
            @Nullable String introducedVersionReplacement) throws SQLException {
        return run(connections, checksTable, violationsTable, legacyToCatalogCheckIds,
                introducedVersionReplacement, () -> {});
    }

    static CheckCatalogRepairResult run(
            JdbcCheckCatalogPersistence.ConnectionFactory connections, String checksTable,
            String violationsTable, Map<Integer, Integer> legacyToCatalogCheckIds,
            @Nullable String introducedVersionReplacement, Runnable verifyWrite) throws SQLException {
        validateMappings(legacyToCatalogCheckIds);
        try (Connection c = connections.open(); SqlTransaction transaction = new SqlTransaction(c)) {
            long violationsUpdated = rewriteViolationIds(c, violationsTable, legacyToCatalogCheckIds, verifyWrite);
            verifyWrite.run();
            long versionsUpdated = repairStubVersions(c, checksTable, introducedVersionReplacement, verifyWrite);
            verifyWrite.run();
            transaction.commit();
            return new CheckCatalogRepairResult(legacyToCatalogCheckIds.size(), violationsUpdated, versionsUpdated);
        }
    }

    /** Sequential updates are safe only for disjoint source and destination IDs.
     * Command-side planning excludes existing catalog IDs. Enforce that invariant on direct callers too. */
    static void validateMappings(Map<Integer, Integer> mappings) {
        for (int target : mappings.values()) {
            Integer next = mappings.get(target);
            if (next != null && next != target) {
                throw new IllegalArgumentException("Overlapping check-ID mapping at " + target);
            }
        }
    }

    private static long rewriteViolationIds(
            Connection c,
            String violationsTable,
            Map<Integer, Integer> legacyToCatalogCheckIds, Runnable verifyWrite) throws SQLException {
        if (legacyToCatalogCheckIds.isEmpty()) return 0L;
        long updated = 0L;
        try (PreparedStatement ps = c.prepareStatement(
                "UPDATE " + violationsTable + " SET check_id = ? WHERE check_id = ?")) {
            for (Map.Entry<Integer, Integer> e : legacyToCatalogCheckIds.entrySet()) {
                int legacyId = e.getKey();
                int catalogId = e.getValue();
                if (legacyId == catalogId) continue;
                ps.setInt(1, catalogId);
                ps.setInt(2, legacyId);
                verifyWrite.run();
                updated += ps.executeUpdate();
            }
        }
        return updated;
    }

    private static long repairStubVersions(
            Connection c,
            String checksTable,
            @Nullable String introducedVersionReplacement, Runnable verifyWrite) throws SQLException {
        if (introducedVersionReplacement == null || introducedVersionReplacement.isBlank()) return 0L;
        try (PreparedStatement ps = c.prepareStatement(
                "UPDATE " + checksTable
                        + " SET introduced_version = ? WHERE introduced_version = ?")) {
            ps.setString(1, introducedVersionReplacement);
            ps.setString(2, STUB_VERSION);
            verifyWrite.run();
            return ps.executeUpdate();
        }
    }
}
