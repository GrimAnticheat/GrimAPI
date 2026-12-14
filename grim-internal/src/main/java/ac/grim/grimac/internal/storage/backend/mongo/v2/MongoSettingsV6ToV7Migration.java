package ac.grim.grimac.internal.storage.backend.mongo.v2;

import ac.grim.grimac.api.storage.kind.KeyValueScoped;
import ac.grim.grimac.api.storage.registry.Migration;
import ac.grim.grimac.api.storage.registry.MigrationContext;
import ac.grim.grimac.api.storage.registry.StoreId;
import ac.grim.grimac.internal.storage.core.WriteGuard;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import org.bson.Document;
import org.jetbrains.annotations.ApiStatus;
import org.jetbrains.annotations.NotNull;

import java.util.Arrays;
import java.util.List;
import java.util.logging.Logger;

/**
 * Migrate {@code grim_settings} from the v6 layout (one document per
 * {@code (scope, scope_key, key)} with a flat {@code value} field) to the
 * v7 layout (one document per {@code (scope, scope_key)} with a
 * {@code values} sub-document and embedded keys).
 *
 * <p>Verify the tenant count before promoting the aggregation output.
 * An interrupted swap leaves the original and the staging data intact.
 */
@ApiStatus.Internal
public final class MongoSettingsV6ToV7Migration implements Migration<KeyValueScoped<?, ?>> {

    @Override public int fromVersion() { return 0; }   // pre-v7 baseline
    @Override public int toVersion()   { return 1; }   // v7-shaped per-tenant envelope

    @Override
    public void apply(@NotNull MigrationContext ctx, @NotNull StoreId id, @NotNull KeyValueScoped<?, ?> kind) throws Exception {
        if (!(ctx instanceof MongoMigrationContext mctx)) {
            throw new IllegalArgumentException(
                "MongoSettingsV6ToV7Migration requires a MongoMigrationContext; got " + ctx.getClass().getName());
        }
        run(mctx.database(), mctx.logger(), id);
    }

    private void run(@NotNull MongoDatabase db, @NotNull Logger logger, @NotNull StoreId id) throws Exception {
        MongoV6Migration migration = new MongoV6Migration(db, id.physicalName());
        String canonical = migration.canonical;
        String staging = migration.staging;
        db = migration.db;
        MongoCollection<Document> src = db.getCollection(canonical);
        if (!migration.startRegular(first -> first.containsKey("values") && !first.containsKey("key"))) return;
        long sourceCount = src.countDocuments();
        aggregateInto(db, canonical, staging);
        long sourceTenants = countDistinctTenants(src);
        long stagingCount = db.getCollection(staging).countDocuments();
        if (stagingCount != sourceTenants) {
            throw new IllegalStateException(
                "tenant count mismatch: source distinct=" + sourceTenants
                    + " staging docs=" + stagingCount + " (source rows=" + sourceCount + ")");
        }

        migration.promote();
        logger.info(() -> "Migrated " + sourceCount + " settings into " + stagingCount
                + " envelopes. Original retained at " + migration.backup);
    }

    private static void aggregateInto(@NotNull MongoDatabase db, @NotNull String sourceName,
                                      @NotNull String target) {
        List<Document> pipeline = Arrays.asList(
            new Document("$group", new Document()
                .append("_id", new Document()
                    .append("scope", "$scope")
                    .append("scope_key", "$scope_key"))
                .append("pairs", new Document("$push", new Document()
                    .append("k", "$key")
                    .append("v", "$value")))
                .append("updated_at", new Document("$max", "$updated_at"))),
            new Document("$project", new Document()
                .append("values", new Document("$arrayToObject", "$pairs"))
                .append("updated_at", 1)),
            new Document("$out", target));
        WriteGuard.verify();
        db.getCollection(sourceName).aggregate(pipeline).toCollection();
    }

    /** Count distinct (scope, scope_key) tuples in the source — the expected destination count. */
    private static long countDistinctTenants(@NotNull MongoCollection<Document> src) {
        List<Document> pipeline = Arrays.asList(
            new Document("$group", new Document("_id", new Document()
                .append("scope", "$scope")
                .append("scope_key", "$scope_key"))),
            new Document("$count", "n"));
        Document r = src.aggregate(pipeline).first();
        return r == null ? 0L : ((Number) r.get("n")).longValue();
    }
}
