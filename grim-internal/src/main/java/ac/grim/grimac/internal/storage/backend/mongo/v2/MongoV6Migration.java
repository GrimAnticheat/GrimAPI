package ac.grim.grimac.internal.storage.backend.mongo.v2;

import ac.grim.grimac.internal.storage.core.WriteGuard;
import com.mongodb.MongoNamespace;
import com.mongodb.ReadPreference;
import com.mongodb.WriteConcern;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.Updates;
import org.bson.Document;
import org.bson.types.ObjectId;

import java.util.function.Predicate;

/**
 * An offline migration owns one durable claim per physical collection. A crash
 * leaves the claim in place. Only the original attempt may record completion,
 * after its copy and indexes are verified. No startup ever restores a backup.
 */
final class MongoV6Migration {
    static final String MARKERS = "grim_v6_migrations";
    enum Layout { LEGACY, TIME_SERIES, EMPTY, CURRENT, MISSING }

    final MongoDatabase db;
    final String canonical;
    final String backup;
    final String staging;
    private final MongoCollection<Document> markers;
    private final Document claim;

    MongoV6Migration(MongoDatabase db, String canonical) {
        this.db = db.withReadPreference(ReadPreference.primary()).withWriteConcern(WriteConcern.MAJORITY);
        this.canonical = canonical;
        this.backup = canonical + "_v6_bak";
        this.staging = canonical + "_v7_migrating";
        this.markers = this.db.getCollection(MARKERS);
        this.claim = new Document("_id", canonical).append("state", "copying").append("attempt", new ObjectId());
    }

    /** Called before ensureStore can obscure a failed rename by creating an empty collection. */
    void requireFresh() {
        if (exists(backup) || exists(staging) || markers.find(Filters.eq("_id", canonical)).first() != null) {
            throw ambiguous();
        }
    }

    boolean startRegular(Predicate<Document> current) {
        Document first = db.getCollection(canonical).find().first();
        if (first == null) return start(exists(canonical) ? Layout.EMPTY : Layout.MISSING);
        return start(current.test(first) ? Layout.CURRENT : Layout.LEGACY);
    }

    boolean start(Layout layout) {
        if (layout == Layout.MISSING) {
            requireFresh();
            return false;
        }
        Document marker = markers.find(Filters.eq("_id", canonical)).first();
        if (exists(staging)) throw ambiguous();
        if (marker != null) {
            if (!"complete".equals(marker.get("state")) || layout == Layout.LEGACY) throw ambiguous();
            return false;
        }
        // Older regular collections were promoted by atomic rename. A nonempty
        // v7 envelope proves promotion. A time series was populated in place,
        // so even equal source and target counts cannot prove completion.
        if (exists(backup) && layout != Layout.CURRENT) {
            if (layout != Layout.EMPTY || db.getCollection(backup).find().first() != null) throw ambiguous();
        }
        if (layout != Layout.LEGACY) return false;
        WriteGuard.verify();
        markers.insertOne(claim);
        return true;
    }

    void promote() {
        WriteGuard.verify();
        db.getCollection(canonical).renameCollection(new MongoNamespace(db.getName(), backup));
        WriteGuard.verify();
        db.getCollection(staging).renameCollection(new MongoNamespace(db.getName(), canonical));
        complete();
    }

    void complete() {
        WriteGuard.verify();
        if (markers.updateOne(claim, Updates.set("state", "complete")).getModifiedCount() != 1L) throw ambiguous();
    }

    private boolean exists(String name) {
        return db.listCollections().filter(Filters.eq("name", name)).first() != null;
    }

    private IllegalStateException ambiguous() {
        return new IllegalStateException("Interrupted or ambiguous v6 migration of " + canonical
                + ". Reconcile " + canonical + ", " + backup + ", " + staging + " and " + MARKERS
                + " offline before retrying. No backup will be restored automatically.");
    }
}
