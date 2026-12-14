package ac.grim.grimac.internal.storage.backend.mongo.v2;

import ac.grim.grimac.api.storage.backend.Backend;
import ac.grim.grimac.api.storage.backend.BackendException;
import ac.grim.grimac.api.storage.check.CheckCatalogRepairResult;
import ac.grim.grimac.api.storage.check.CheckCatalogRow;
import ac.grim.grimac.internal.storage.checks.JdbcCheckCatalogRepair;
import ac.grim.grimac.internal.storage.core.WriteGuard;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.Updates;
import org.bson.Document;
import org.jetbrains.annotations.ApiStatus;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

@ApiStatus.Internal
public final class MongoCheckCatalogRepair {
    private MongoCheckCatalogRepair() {}

    private static MongoDatabase database(Backend backend) throws BackendException {
        return backend.unwrap(MongoDatabase.class)
                .orElseThrow(() -> new BackendException("MongoDB unavailable for check-catalog repair"));
    }

    public static @NotNull List<CheckCatalogRow> load(Backend backend, String checksStore) throws BackendException {
        MongoDatabase db = database(backend);
        List<CheckCatalogRow> out = new ArrayList<>();
        for (Document d : db.getCollection(checksStore).find()) {
            Number id = d.get("check_id") instanceof Number n ? n
                    : (d.get("_id") instanceof Number n2 ? n2 : null);
            String stableKey = d.getString("stable_key");
            if (stableKey == null && d.get("_id") instanceof String s) stableKey = s;
            if (id == null || stableKey == null) continue;
            Number introducedAt = d.get("introduced_at") instanceof Number n ? n : null;
            out.add(new CheckCatalogRow(
                    id.intValue(),
                    stableKey,
                    d.getString("display"),
                    d.getString("description"),
                    d.getString("introduced_version"),
                    introducedAt == null ? 0L : introducedAt.longValue()));
        }
        return out;
    }

    public static @NotNull CheckCatalogRepairResult run(
            @NotNull Backend backend,
            @NotNull String checksColl,
            @NotNull String violationsColl,
            @NotNull Map<Integer, Integer> legacyToCatalogCheckIds,
            @Nullable String introducedVersionReplacement, Runnable verifyWrite) throws BackendException {
        MongoDatabase db = database(backend);
        long violationsUpdated = 0L;
        MongoCollection<Document> violations = db.getCollection(violationsColl);
        for (Map.Entry<Integer, Integer> e : legacyToCatalogCheckIds.entrySet()) {
            if (e.getKey().equals(e.getValue())) continue;
            verifyWrite.run();
            WriteGuard.verify();
            violationsUpdated += violations.updateMany(
                    Filters.eq("meta.check_id", e.getKey()),
                    Updates.set("meta.check_id", e.getValue())).getModifiedCount();
        }
        long versionsUpdated = 0L;
        if (introducedVersionReplacement != null && !introducedVersionReplacement.isBlank()) {
            verifyWrite.run();
            WriteGuard.verify();
            versionsUpdated = db.getCollection(checksColl).updateMany(
                    Filters.eq("introduced_version", JdbcCheckCatalogRepair.STUB_VERSION),
                    Updates.set("introduced_version", introducedVersionReplacement)).getModifiedCount();
        }
        return new CheckCatalogRepairResult(legacyToCatalogCheckIds.size(), violationsUpdated, versionsUpdated);
    }
}
