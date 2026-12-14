package ac.grim.grimac.internal.storage.checks;

import ac.grim.grimac.api.storage.backend.Backend;
import ac.grim.grimac.api.storage.backend.BackendException;
import ac.grim.grimac.api.storage.category.BuiltinStores;
import ac.grim.grimac.api.storage.check.CheckCatalogRepairResult;
import ac.grim.grimac.api.storage.check.CheckCatalogRow;
import ac.grim.grimac.internal.storage.backend.mongo.v2.MongoBackend;
import ac.grim.grimac.internal.storage.backend.mongo.v2.MongoCheckCatalogRepair;
import ac.grim.grimac.internal.storage.backend.redis.v2.RedisBackend;
import ac.grim.grimac.internal.storage.backend.redis.v2.RedisCheckCatalogRepair;
import org.jetbrains.annotations.ApiStatus;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import javax.sql.DataSource;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Loads live check-catalog rows directly from a target {@link Backend} and
 * executes in-place legacy check-id repair across SQL, Mongo, and Redis.
 */
@ApiStatus.Internal
public final class CheckCatalogRepairRunner {

    private CheckCatalogRepairRunner() {}

    /**
     * Reads all persisted check-catalog rows directly from {@code backend}
     * (never from a process-local {@link CheckRegistry}), so repair plans
     * always reflect the authoritative database catalog.
     */
    public static @NotNull List<CheckCatalogRow> loadCatalogRows(@NotNull Backend backend) throws BackendException {
        String checksStore = BuiltinStores.CHECK_CATALOG_ID.physicalName();

        Optional<DataSource> ds = backend.unwrap(DataSource.class);
        if (ds.isPresent()) {
            List<CheckCatalogRow> out = new ArrayList<>();
            for (CheckCatalogRow row : new JdbcCheckCatalogPersistence(ds.get()::getConnection, checksStore).loadAll()) {
                out.add(row);
            }
            return out;
        }

        if (MongoBackend.ID.equals(backend.id())) return MongoCheckCatalogRepair.load(backend, checksStore);
        if (RedisBackend.ID.equals(backend.id())) return RedisCheckCatalogRepair.load(backend, checksStore);
        throw new BackendException("backend '" + backend.id() + "' does not support check-catalog repair");
    }

    public static @NotNull CheckCatalogRepairResult run(
            @NotNull Backend backend,
            @NotNull Map<Integer, Integer> legacyToCatalogCheckIds,
            @Nullable String introducedVersionReplacement) throws BackendException {
        return run(backend, legacyToCatalogCheckIds, introducedVersionReplacement, () -> {});
    }

    public static @NotNull CheckCatalogRepairResult run(
            @NotNull Backend backend,
            @NotNull Map<Integer, Integer> legacyToCatalogCheckIds,
            @Nullable String introducedVersionReplacement, @NotNull Runnable verifyWrite) throws BackendException {
        JdbcCheckCatalogRepair.validateMappings(legacyToCatalogCheckIds);
        verifyWrite.run();
        String checksStore = BuiltinStores.CHECK_CATALOG_ID.physicalName();
        String violationsStore = BuiltinStores.VIOLATIONS_ID.physicalName();

        Optional<DataSource> ds = backend.unwrap(DataSource.class);
        if (ds.isPresent()) {
            try {
                return JdbcCheckCatalogRepair.run(
                        ds.get()::getConnection,
                        checksStore,
                        violationsStore,
                        legacyToCatalogCheckIds,
                        introducedVersionReplacement, verifyWrite);
            } catch (SQLException e) {
                throw new BackendException("SQL check-catalog repair failed on " + backend.id(), e);
            }
        }

        if (MongoBackend.ID.equals(backend.id())) {
            return MongoCheckCatalogRepair.run(backend, checksStore, violationsStore,
                    legacyToCatalogCheckIds, introducedVersionReplacement, verifyWrite);
        }
        if (RedisBackend.ID.equals(backend.id())) {
            return RedisCheckCatalogRepair.run(backend, checksStore, violationsStore,
                    legacyToCatalogCheckIds, introducedVersionReplacement, verifyWrite);
        }
        throw new BackendException("backend '" + backend.id() + "' does not support check-catalog repair");
    }
}
