package ac.grim.grimac.internal.storage.backend.mongo.v2;

import ac.grim.grimac.api.storage.codec.EncodeShape;
import ac.grim.grimac.api.storage.kind.Entity;
import ac.grim.grimac.api.storage.kind.IndexSpec;
import ac.grim.grimac.api.storage.registry.Migration;
import ac.grim.grimac.api.storage.registry.MigrationContext;
import ac.grim.grimac.api.storage.registry.StoreId;
import ac.grim.grimac.internal.storage.codec.bson.BsonBinaries;
import ac.grim.grimac.internal.storage.core.WriteGuard;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.IndexOptions;
import com.mongodb.client.model.Indexes;
import org.bson.BsonBinarySubType;
import org.bson.Document;
import org.bson.conversions.Bson;
import org.bson.types.Binary;
import org.jetbrains.annotations.ApiStatus;
import org.jetbrains.annotations.NotNull;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.logging.Logger;

/**
 * v6 → v7 UUID-subtype + idField projection for a UUID-keyed Entity
 * Mongo collection.
 *
 * <p>Two impedances exist between the legacy {@code MongoBackend}
 * write path and the v2 {@code MongoEntityAdapter} read path:
 * <ol>
 *   <li><strong>BsonBinary subtype.</strong> Legacy writes UUIDs via
 *       {@code new BsonBinary(byte[])} → subtype 0 (generic). v2 writes
 *       and queries UUIDs via {@link BsonBinaries#uuidBinary} → subtype
 *       4 ({@code UUID_STANDARD}). BSON binary equality is
 *       subtype-aware: a v2 {@code findOne(_id = X-subtype4)} silently
 *       misses a stored subtype-0 doc.</li>
 *   <li><strong>{@code _id} vs shape's {@code idField}.</strong> Legacy
 *       stores the @Id value ONLY in Mongo's {@code _id}. v2 codec
 *       expects it under the shape's {@code idField()} (e.g.
 *       {@code session_id}). The doc-read path's
 *       {@link MongoEntityAdapter#projectIdIfMissing} aliases at read
 *       time too, but pre-aliasing here lets index queries on the
 *       idField column work too.</li>
 * </ol>
 *
 * <p>The verified staging collection and all of its indexes are
 * promoted by rename. The old collection is retained, even if a later
 * run has deleted every live row. Interrupted swaps require offline review.
 */
@ApiStatus.Internal
public final class MongoEntityV6ToV7UuidSubtypeMigration implements Migration<Entity<?, ?, ?>> {

    @Override public int fromVersion() { return 0; }
    @Override public int toVersion()   { return 1; }

    @Override
    public void apply(@NotNull MigrationContext ctx, @NotNull StoreId id, @NotNull Entity<?, ?, ?> kind) throws Exception {
        if (!(ctx instanceof MongoMigrationContext mctx)) {
            throw new IllegalArgumentException(
                "MongoEntityV6ToV7UuidSubtypeMigration requires a MongoMigrationContext; got " + ctx.getClass().getName());
        }
        EncodeShape shape = kind.codec().shape();
        List<String> uuidFields = new ArrayList<>();
        boolean idIsUuid = false;
        for (EncodeShape.FieldDef f : shape.fields()) {
            if (f.javaType() == UUID.class) {
                uuidFields.add(f.name());
                if (f.name().equals(shape.idField())) idIsUuid = true;
            }
        }
        if (uuidFields.isEmpty()) {
            // No UUID fields → impedance doesn't apply. E.g. checks
            // (stableKey is String) — nothing to do.
            return;
        }
        run(mctx.database(), mctx.logger(), id, kind, uuidFields, idIsUuid, shape.idField());
    }

    private void run(@NotNull MongoDatabase db, @NotNull Logger logger, @NotNull StoreId id,
                     @NotNull Entity<?, ?, ?> kind,
                     @NotNull List<String> uuidFields, boolean idIsUuid, @NotNull String idField) {
        MongoV6Migration migration = new MongoV6Migration(db, id.physicalName());
        String canonical = migration.canonical;
        String staging = migration.staging;
        db = migration.db;
        MongoCollection<Document> src = db.getCollection(canonical);
        if (!migration.startRegular(first -> looksAlreadyMigrated(first, idIsUuid, idField))) return;

        long copied = rebuildStaging(db, canonical, staging, kind, uuidFields, idIsUuid, idField, logger);
        long sourceCountFinal = src.countDocuments();
        if (sourceCountFinal != copied) {
            throw new IllegalStateException(
                "source/staging divergence: source=" + sourceCountFinal + " copied=" + copied
                    + ". Reconcile offline before retrying.");
        }

        migration.promote();
        logger.info(() -> "Migrated " + copied + " rows. Original retained at " + migration.backup);
    }

    private long rebuildStaging(@NotNull MongoDatabase db, @NotNull String sourceName,
                                @NotNull String staging, @NotNull Entity<?, ?, ?> kind,
                                @NotNull List<String> uuidFields, boolean idIsUuid,
                                @NotNull String idField, @NotNull Logger logger) {
        WriteGuard.verify();
        db.createCollection(staging);
        MongoCollection<Document> stagingColl = db.getCollection(staging);
        // Apply secondary indexes BEFORE the rename so they ride along
        // when staging becomes canonical.
        applySecondaryIndexes(stagingColl, kind, logger);

        MongoCollection<Document> source = db.getCollection(sourceName);
        long copied = 0;
        List<Document> batch = new ArrayList<>(500);
        for (Document d : source.find().noCursorTimeout(true).batchSize(500)) {
            batch.add(rewrite(d, uuidFields, idIsUuid, idField));
            if (batch.size() >= 500) {
                WriteGuard.verify();
                stagingColl.insertMany(batch);
                copied += batch.size();
                batch.clear();
            }
        }
        if (!batch.isEmpty()) {
            WriteGuard.verify();
            stagingColl.insertMany(batch);
            copied += batch.size();
        }

        long stagingCount = stagingColl.countDocuments();
        if (stagingCount != copied) {
            throw new IllegalStateException(
                "staging post-copy count mismatch: copied=" + copied + " in_staging=" + stagingCount);
        }
        return copied;
    }

    private static @NotNull Document rewrite(@NotNull Document d, @NotNull List<String> uuidFields,
                                             boolean idIsUuid, @NotNull String idField) {
        Document out = new Document(d);
        for (String fieldName : uuidFields) {
            String storedName = fieldName.equals(idField) ? "_id" : fieldName;
            Object val = out.get(storedName);
            if (!(val instanceof Binary bin)) continue;
            if (bin.getType() != BsonBinarySubType.BINARY.getValue() || bin.getData().length != 16) continue;
            UUID u = bytesToUuid(bin.getData());
            out.put(storedName, BsonBinaries.uuidBinary(u));
        }
        // Project _id → idField (e.g. session_id) so the v2 codec
        // finds the field at the name it expects.
        if (idIsUuid && out.get(idField) == null) {
            Object curId = out.get("_id");
            if (curId != null) out.put(idField, curId);
        }
        return out;
    }

    private static boolean looksAlreadyMigrated(@NotNull Document first, boolean idIsUuid, @NotNull String idField) {
        Object idVal = first.get("_id");
        if (idIsUuid) {
            // v2-shaped: _id is subtype-4 binary (driver decodes to UUID)
            // OR idField is populated.
            if (idVal instanceof UUID) return first.get(idField) != null;
            if (idVal instanceof Binary b
                    && b.getType() == BsonBinarySubType.UUID_STANDARD.getValue()) {
                return first.get(idField) != null;
            }
            return false;
        }
        // Non-UUID-keyed entity (shouldn't be in this migration's
        // scope, but defensive): just check the idField is populated.
        return first.get(idField) != null;
    }

    /**
     * Apply the kind's declared secondary indexes to a staging
     * collection so they survive the rename into canonical. Mirrors
     * the index-creation logic in
     * {@code MongoEntityAdapter.ensureStore} but operates on a
     * caller-supplied collection (staging) rather than deriving from
     * a {@link StoreId}. Swallows Mongo error 85 (IndexOptionsConflict)
     * so re-runs against a partially-indexed staging don't crash.
     */
    private static void applySecondaryIndexes(@NotNull MongoCollection<Document> coll,
                                              @NotNull Entity<?, ?, ?> kind,
                                              @NotNull Logger logger) {
        for (IndexSpec spec : kind.secondaryIndexes()) {
            tryCreateIndex(coll, buildIndex(spec),
                new IndexOptions().unique(spec.unique()).name(spec.name()), logger);
            if (spec.caseInsensitivePrefix()) {
                for (String f : spec.fields()) {
                    String field = stripDir(f);
                    tryCreateIndex(coll, Indexes.ascending(field + "_lower"),
                        new IndexOptions().name(spec.name() + "_lower"), logger);
                }
            }
        }
    }

    private static void tryCreateIndex(@NotNull MongoCollection<Document> coll, @NotNull Bson keys,
                                       @NotNull IndexOptions opts, @NotNull Logger logger) {
        try {
            WriteGuard.verify();
            coll.createIndex(keys, opts);
        } catch (com.mongodb.MongoCommandException mce) {
            if (mce.getErrorCode() == 85 /* IndexOptionsConflict */) {
                logger.fine(() -> "index " + opts.getName() + " on staging conflicts with existing equivalent; ignoring");
                return;
            }
            throw mce;
        }
    }

    private static @NotNull Bson buildIndex(@NotNull IndexSpec spec) {
        if (spec.fields().size() == 1) {
            String f = spec.fields().get(0);
            return f.startsWith("-") ? Indexes.descending(stripDir(f)) : Indexes.ascending(stripDir(f));
        }
        List<Bson> parts = new ArrayList<>(spec.fields().size());
        for (String f : spec.fields()) {
            parts.add(f.startsWith("-") ? Indexes.descending(stripDir(f)) : Indexes.ascending(stripDir(f)));
        }
        return Indexes.compoundIndex(parts);
    }

    private static @NotNull String stripDir(@NotNull String f) {
        return f.startsWith("-") ? f.substring(1) : f;
    }

    private static UUID bytesToUuid(byte[] b) {
        java.nio.ByteBuffer buf = java.nio.ByteBuffer.wrap(b);
        return new UUID(buf.getLong(), buf.getLong());
    }
}
