package ac.grim.grimac.internal.storage.backend.mongo.v2;

import ac.grim.grimac.api.storage.codec.EncodeShape;
import ac.grim.grimac.api.storage.kind.EventStream;
import ac.grim.grimac.api.storage.registry.Migration;
import ac.grim.grimac.api.storage.registry.MigrationContext;
import ac.grim.grimac.api.storage.registry.StoreId;
import ac.grim.grimac.internal.storage.codec.CapturedBindings;
import ac.grim.grimac.internal.storage.codec.CodecIntrospection;
import ac.grim.grimac.internal.storage.codec.RecordLayout;
import ac.grim.grimac.internal.storage.codec.bson.BsonBinaries;
import ac.grim.grimac.internal.storage.codec.bson.BsonCodecs;
import ac.grim.grimac.internal.storage.codec.bson.BsonTsCodec;
import ac.grim.grimac.internal.storage.core.WriteGuard;
import com.mongodb.MongoNamespace;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.CreateCollectionOptions;
import com.mongodb.client.model.RenameCollectionOptions;
import com.mongodb.client.model.TimeSeriesGranularity;
import com.mongodb.client.model.TimeSeriesOptions;
import org.bson.BsonBinaryWriter;
import org.bson.Document;
import org.bson.RawBsonDocument;
import org.bson.io.BasicOutputBuffer;
import org.jetbrains.annotations.ApiStatus;
import org.jetbrains.annotations.NotNull;

import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.UUID;
import java.util.logging.Logger;

/**
 * MongoDB cannot rename a time-series view. Move the regular collection
 * aside once, populate the new time series in place and keep the original
 * for offline reconciliation. A failed copy never exposes a usable route.
 */
@ApiStatus.Internal
public final class MongoViolationsV6ToV7Migration implements Migration<EventStream<?, ?>> {

    private static final int BATCH = 5_000;

    @Override public int fromVersion() { return 0; }    // pre-v7 baseline
    @Override public int toVersion()   { return 1; }    // first v7-shaped version of the store

    @Override
    public void apply(@NotNull MigrationContext ctx, @NotNull StoreId id, @NotNull EventStream<?, ?> kind) throws Exception {
        if (!(ctx instanceof MongoMigrationContext mctx)) {
            throw new IllegalArgumentException(
                "MongoViolationsV6ToV7Migration requires a MongoMigrationContext; got " + ctx.getClass().getName());
        }
        MongoV6Migration migration = new MongoV6Migration(mctx.database(), id.physicalName());
        MongoDatabase db = migration.db;
        String canonical = migration.canonical;
        Document info = db.listCollections().filter(new Document("name", canonical)).first();
        if (!migration.start(layout(info))) return;

        WriteGuard.verify();
        db.getCollection(canonical).renameCollection(
            new MongoNamespace(db.getName(), migration.backup), new RenameCollectionOptions());
        createTimeseries(db, canonical, kind);
        streamCopy(db, migration.backup, canonical, kind, mctx.logger());
        MongoEventStreamAdapter.ensureIndexes(db.getCollection(canonical), kind, mctx.logger());
        applyTtl(db, canonical, kind);
        migration.complete();
        mctx.logger().info(() -> "Migrated " + canonical + " to a time series. Original retained at " + migration.backup);
    }

    private static MongoV6Migration.Layout layout(Document info) {
        if (info == null) return MongoV6Migration.Layout.MISSING;
        Document options = info.get("options", Document.class);
        if ("timeseries".equals(info.getString("type")) || (options != null && options.containsKey("timeseries"))) {
            return MongoV6Migration.Layout.TIME_SERIES;
        }
        if ("collection".equals(info.getString("type"))) return MongoV6Migration.Layout.LEGACY;
        throw new IllegalStateException("Cannot migrate MongoDB collection of type " + info.get("type"));
    }

    private void createTimeseries(@NotNull MongoDatabase db, @NotNull String name,
                                  @NotNull EventStream<?, ?> kind) {
        TimeSeriesOptions tsOpts = new TimeSeriesOptions(kind.timestampField())
            .metaField("meta")
            .granularity(toMongoGranularity(kind));
        // Don't apply TTL here — TTL monitor could delete rows
        // mid-copy whose timestamp falls outside retention. collMod
        // after copy completes.
        WriteGuard.verify();
        db.createCollection(name, new CreateCollectionOptions().timeSeriesOptions(tsOpts));
    }

    private void streamCopy(@NotNull MongoDatabase db, @NotNull String fromName, @NotNull String toName,
                            @NotNull EventStream<?, ?> kind, @NotNull Logger logger) throws Exception {
        MongoCollection<Document> src = db.getCollection(fromName);
        MongoCollection<RawBsonDocument> dst = db.getCollection(toName, RawBsonDocument.class);
        @SuppressWarnings({"rawtypes", "unchecked"})
        BsonTsCodec codec = BsonCodecs.timeseries(kind.recordType());

        long total = src.countDocuments();
        long copied = 0;
        BasicOutputBuffer buf = new BasicOutputBuffer(256);
        List<RawBsonDocument> pending = new ArrayList<>(BATCH);

        for (Document v6 : src.find().noCursorTimeout(true).batchSize(BATCH)) {
            Object record = decodeV6Doc(v6, kind);
            buf.truncateToPosition(0);
            BsonBinaryWriter writer = new BsonBinaryWriter(buf);
            try {
                @SuppressWarnings("unchecked")
                BsonTsCodec untyped = (BsonTsCodec) codec;
                untyped.encode(record, writer);
            } finally {
                writer.close();
            }
            pending.add(new RawBsonDocument(buf.toByteArray()));
            if (pending.size() >= BATCH) {
                WriteGuard.verify();
                dst.insertMany(pending);
                copied += pending.size();
                pending.clear();
                long pct = total > 0 ? (copied * 100 / total) : 0;
                logger.fine(() -> "migrated " + pct + "%");
            }
        }
        if (!pending.isEmpty()) {
            WriteGuard.verify();
            dst.insertMany(pending);
            copied += pending.size();
        }

        long destCount = dst.countDocuments();
        if (destCount != copied) {
            throw new IllegalStateException(
                "post-copy count mismatch: copied=" + copied + " in_dest=" + destCount);
        }
        long sourceCountFinal = src.countDocuments();
        // Offline-only: any source/dest divergence means live writes
        // happened during the migration window. The operator must
        // stop legacy writers + re-run.
        if (total != copied || sourceCountFinal != copied) {
            throw new IllegalStateException(
                "source/destination divergence: initial=" + total + " source=" + sourceCountFinal + " copied=" + copied
                    + ". Reconcile offline before retrying.");
        }
    }

    private void applyTtl(@NotNull MongoDatabase db, @NotNull String name,
                          @NotNull EventStream<?, ?> kind) {
        if (kind.retention() == null) return;
        WriteGuard.verify();
        db.runCommand(new Document()
            .append("collMod", name)
            .append("expireAfterSeconds", kind.retention().toSeconds()));
    }

    // ============================== helpers ==============================

    private static @NotNull TimeSeriesGranularity toMongoGranularity(@NotNull EventStream<?, ?> kind) {
        return switch (kind.granularity()) {
            case SECONDS -> TimeSeriesGranularity.SECONDS;
            case MINUTES -> TimeSeriesGranularity.MINUTES;
            case HOURS   -> TimeSeriesGranularity.HOURS;
        };
    }

    /**
     * Decode a v6 Document (flat, snake_case scalars) into the record
     * shape the v7 codec expects. The v6 violations collection is the only
     * caller of this method today; Entity/KVScoped variants of the migration
     * will ship in their own classes.
     * <p>
     * Reads the encoded field names from the codec's {@link EncodeShape}
     * so {@code @Name("occurred_at")} overrides are honoured — without
     * this, the v6 doc's {@code occurred_at} would be missed
     * (snake_case of {@code occurredEpochMs} is {@code occurred_epoch_ms}),
     * producing silently-corrupt migrated rows with timestamps stuck at
     * {@code Date(0)}.
     */
    private static @NotNull Object decodeV6Doc(@NotNull Document v6, @NotNull EventStream<?, ?> kind) {
        try {
            Class<?> rec = kind.recordType();
            EncodeShape shape = CodecIntrospection.inspect(rec);
            RecordLayout layout = CapturedBindings.layout(rec);
            if (layout == null) layout = RecordLayout.fromReflection(rec, shape);
            Class<?>[] paramTypes = layout.ctorParamTypes();

            // Full-arity arg array; persistent fields placed by recordIndex,
            // transient slots left at their Java default. The v6 violations
            // record has no transients (Entity/KVScoped migrations ship in
            // their own classes), so every slot is written below.
            Object[] args = new Object[paramTypes.length];
            for (EncodeShape.FieldDef f : shape.fields()) {
                int pos = f.recordIndex();
                String encoded = f.name();
                args[pos] = coerceV6Value(v6, v6.get(encoded), paramTypes[pos], encoded);
            }

            // Bind the canonical constructor by param types — no RecordComponents
            // (Allatori strips that attribute; the captured layout carries the types).
            MethodHandle ctor = MethodHandles.privateLookupIn(rec, MethodHandles.lookup())
                .findConstructor(rec, MethodType.methodType(void.class, paramTypes));
            return ctor.invokeWithArguments(args);
        } catch (Throwable t) {
            throw new IllegalStateException("v6 decode failed for event " + v6.get("id"), t);
        }
    }

    private static Object coerceV6Value(@NotNull Document v6, Object raw, @NotNull Class<?> javaType, @NotNull String encoded) {
        if (raw == null) {
            if (javaType.isPrimitive()) {
                if (javaType == int.class) return 0;
                if (javaType == long.class) return 0L;
                if (javaType == double.class) return 0d;
                if (javaType == float.class) return 0f;
                if (javaType == boolean.class) return false;
                throw new IllegalStateException("unsupported primitive " + javaType + " in v6 field " + encoded);
            }
            return null;
        }
        if (javaType == int.class || javaType == Integer.class) return ((Number) raw).intValue();
        if (javaType == long.class || javaType == Long.class) {
            if (raw instanceof java.util.Date d) return d.getTime();
            return ((Number) raw).longValue();
        }
        if (javaType == double.class || javaType == Double.class) return ((Number) raw).doubleValue();
        if (javaType == float.class || javaType == Float.class) return ((Number) raw).floatValue();
        if (javaType == boolean.class || javaType == Boolean.class) return raw;
        if (javaType == String.class) return raw.toString();
        if (javaType == UUID.class) return BsonBinaries.toUuid(raw);
        if (javaType == byte[].class) {
            if (raw instanceof byte[] b) return b;
            if (raw instanceof org.bson.types.Binary b) return b.getData();
            if (raw instanceof org.bson.BsonBinary b) return b.getData();
            if ("verbose".equals(encoded) && raw instanceof String s) {
                Object rawFormat = v6.get("verbose_format");
                int format = rawFormat instanceof Number n ? n.intValue() : 0;
                if (format == 1) return Base64.getDecoder().decode(s);
                return s.getBytes(StandardCharsets.UTF_8);
            }
            throw new IllegalStateException("v6 " + encoded + ": unexpected binary type " + raw.getClass().getName());
        }
        if (javaType.isEnum()) {
            int ordinal = ((Number) raw).intValue();
            Object[] values = javaType.getEnumConstants();
            if (ordinal < 0 || ordinal >= values.length) {
                throw new IllegalStateException("v6 " + encoded + ": enum ordinal " + ordinal + " out of range");
            }
            return values[ordinal];
        }
        throw new IllegalStateException("v6 " + encoded + ": unsupported java type " + javaType.getName());
    }
}
