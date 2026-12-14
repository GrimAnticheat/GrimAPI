package ac.grim.grimac.internal.storage.backend.mongo.v2;

import ac.grim.grimac.api.storage.backend.Backend;
import ac.grim.grimac.api.storage.backend.BackendException;
import ac.grim.grimac.api.storage.backend.KindAdapter;
import ac.grim.grimac.api.storage.category.BuiltinStores;
import ac.grim.grimac.api.storage.category.Category;
import ac.grim.grimac.api.storage.event.ViolationEvent;
import ac.grim.grimac.api.storage.kind.EventStream;
import ac.grim.grimac.api.storage.model.SettingScope;
import ac.grim.grimac.api.storage.model.ViolationRecord;
import ac.grim.grimac.api.storage.registry.StoreId;
import ac.grim.grimac.internal.storage.backend.SqlTestDatabases;
import ac.grim.grimac.internal.storage.codec.bson.BsonBinaries;
import ac.grim.grimac.internal.storage.core.V2BackendBootstrap;
import ac.grim.grimac.internal.storage.core.V2Routes;
import ac.grim.grimac.internal.storage.core.WriteGuard;
import ac.grim.grimac.internal.storage.retention.DeleteOlderThanOp;
import com.mongodb.client.MongoDatabase;
import org.bson.Document;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;

import static ac.grim.grimac.api.storage.category.BuiltinStores.*;
import static org.junit.jupiter.api.Assertions.*;

class MongoMigrationRestartTest {
    private static final String LIVE = VIOLATIONS_ID.physicalName();
    private static final String BACKUP = LIVE + "_v6_bak";
    private final String database = SqlTestDatabases.uniqueTable("grim_restart");
    private final SqlTestDatabases.Logs logs = new SqlTestDatabases.Logs();
    private final UUID session = UUID.randomUUID();
    private final UUID player = UUID.randomUUID();
    private Backend backend;
    private MongoDatabase db;

    @BeforeEach
    void open() throws Exception {
        backend = SqlTestDatabases.mongo(logs, database);
        db = backend.unwrap(MongoDatabase.class).orElseThrow();
    }

    @AfterEach
    void cleanUp() throws Exception {
        if (backend == null) return;
        try {
            db.drop();
        } finally {
            backend.close();
        }
    }

    private boolean install(Category<?> category) {
        V2Routes.Builder routes = V2Routes.builder();
        V2BackendBootstrap.Result result = V2BackendBootstrap.install(
                Map.of(category, new V2BackendBootstrap.Binding<>(BuiltinStores.storeIdOf(category), BuiltinStores.kindOf(category))),
                backend, new MongoMigrationContext(db, logs.logger()), routes, logs.logger());
        assertEquals(result.ok(), routes.build().contains(category));
        return result.ok();
    }

    private Document legacy(int n) {
        return new Document("id", BsonBinaries.uuidBinary(new UUID(1, n)))
                .append("session_id", BsonBinaries.uuidBinary(session)).append("player_uuid", BsonBinaries.uuidBinary(player))
                .append("check_id", 7).append("vl", (double) n).append("occurred_at", 1_700_000_000_000L + n)
                .append("verbose", "event" + n).append("verbose_format", 0);
    }

    private KindAdapter<EventStream<ViolationEvent, ViolationRecord>> events() {
        return backend.adapterFor(VIOLATIONS.kind()).orElseThrow();
    }

    private List<String> history() throws BackendException {
        return events().execute(VIOLATIONS_ID, VIOLATIONS.kind(), VIOLATIONS.rangeByTime(0L, Long.MAX_VALUE, null, 50))
                .items().stream().map(ViolationRecord::verbose).toList();
    }

    @Test
    void restartAfterRetentionKeepsNewWritesAndDoesNotRestoreExpiredEvents() throws Exception {
        for (int n = 1; n <= 10; n++) db.getCollection(LIVE).insertOne(legacy(n));
        assertTrue(install(VIOLATIONS));
        List<Document> keys = db.getCollection(LIVE).listIndexes().map(d -> d.get("key", Document.class)).into(new ArrayList<>());
        assertTrue(keys.contains(new Document("occurred_at", 1)));
        for (String field : VIOLATIONS.kind().partitionFields()) {
            assertTrue(keys.contains(new Document("meta." + field, 1).append("occurred_at", 1)));
        }
        events().execute(VIOLATIONS_ID, VIOLATIONS.kind(), VIOLATIONS.deleteOlderThan(1_700_000_000_009L));
        events().writeHandler(VIOLATIONS_ID, VIOLATIONS.kind(), VIOLATIONS).onEvent(
                new ViolationEvent().id(new UUID(1, 11)).sessionId(session).playerUuid(player)
                        .checkId(7).vl(11).occurredEpochMs(1_700_000_000_011L).verbose("event11"), 0L, true);
        assertEquals(List.of("event9", "event10", "event11"), history());
        backend.close();
        open();
        assertTrue(install(VIOLATIONS));
        assertEquals(List.of("event9", "event10", "event11"), history());
        assertEquals(10, db.getCollection(BACKUP).countDocuments());
        events().execute(VIOLATIONS_ID, VIOLATIONS.kind(), VIOLATIONS.deleteOlderThan(1_700_000_000_012L));
        assertTrue(install(VIOLATIONS));
        assertTrue(history().isEmpty());
    }

    @Test
    void unmarkedBackupNeverReplacesOrRepopulatesTheCanonicalCollection() throws Exception {
        db.getCollection(LIVE).insertOne(legacy(1));
        assertTrue(install(VIOLATIONS));
        db.getCollection(MongoV6Migration.MARKERS).deleteOne(new Document("_id", LIVE));
        assertFalse(install(VIOLATIONS), "equal counts alone cannot prove completion");
        assertEquals(List.of("event1"), history());
        db.getCollection(LIVE).drop();
        assertFalse(install(VIOLATIONS));
        assertFalse(db.listCollectionNames().into(new ArrayList<>()).contains(LIVE));
        assertEquals(1, db.getCollection(BACKUP).countDocuments());
    }

    @Test
    void interruptionAfterRenameDoesNotPublishAnIncompleteRoute() throws Exception {
        db.getCollection(LIVE).insertOne(legacy(1));
        WriteGuard.run(() -> {
            if (db.getCollection(BACKUP).countDocuments() > 0) throw new IllegalStateException("interrupted");
        }, () -> assertFalse(install(VIOLATIONS)));
        assertEquals(1, db.getCollection(BACKUP).countDocuments());
        assertFalse(install(VIOLATIONS));
        assertFalse(db.listCollectionNames().into(new ArrayList<>()).contains(LIVE));
    }

    @Test
    void interruptionBeforeCompletionMarkerPreservesCopiedRowsButWithholdsRoute() throws Exception {
        db.getCollection(LIVE).insertOne(legacy(1));
        WriteGuard.run(() -> {
            if (db.getCollection(BACKUP).countDocuments() > 0 && db.getCollection(LIVE).countDocuments() > 0) {
                throw new IllegalStateException("interrupted");
            }
        }, () -> assertFalse(install(VIOLATIONS)));
        assertFalse(install(VIOLATIONS));
        assertEquals(List.of("event1"), history());
        assertEquals(1, db.getCollection(BACKUP).countDocuments());
    }

    @Test
    void revokedGuardBlocksBatchAndRetentionWrites() throws Exception {
        db.getCollection(LIVE).insertOne(legacy(1));
        assertTrue(install(VIOLATIONS));
        AtomicBoolean valid = new AtomicBoolean(true);
        WriteGuard.run(() -> {
            if (!valid.get()) throw new IllegalStateException("revoked");
        }, () -> {
            valid.set(false);
            assertThrows(BackendException.class, () -> events().execute(VIOLATIONS_ID, VIOLATIONS.kind(),
                    new DeleteOlderThanOp(VIOLATIONS, List.of("occurred_at"), 1_700_000_000_100L, 1)));
            assertThrows(BackendException.class, () -> events().writeHandler(VIOLATIONS_ID, VIOLATIONS.kind(), VIOLATIONS)
                    .onEvent(new ViolationEvent().id(UUID.randomUUID()).sessionId(session).playerUuid(player)
                            .checkId(7).vl(2).occurredEpochMs(1_700_000_000_002L).verbose("event2"), 0L, true));
        });
        assertEquals(List.of("event1"), history());
    }

    @Test
    void emptyEntityAndSettingsCollectionsStayEmptyAfterDeletion() throws Exception {
        db.getCollection(PLAYER_IDENTITIES_ID.physicalName()).insertOne(new Document("_id", BsonBinaries.uuidBinary(player))
                .append("current_name", "tester"));
        db.getCollection(SETTINGS_ID.physicalName()).insertOne(new Document("scope", "PLAYER")
                .append("scope_key", player.toString()).append("key", "ALERTS").append("value", new byte[]{1}));
        assertTrue(install(PLAYER_IDENTITIES));
        assertTrue(install(SETTINGS));
        backend.adapterFor(PLAYER_IDENTITIES.kind()).orElseThrow().execute(PLAYER_IDENTITIES_ID,
                PLAYER_IDENTITIES.kind(), PLAYER_IDENTITIES.deleteById(player));
        backend.adapterFor(SETTINGS.kind()).orElseThrow().execute(SETTINGS_ID,
                SETTINGS.kind(), SETTINGS.removeAll(SettingScope.PLAYER, player.toString()));
        assertTrue(install(PLAYER_IDENTITIES));
        assertTrue(install(SETTINGS));
        for (StoreId id : List.of(PLAYER_IDENTITIES_ID, SETTINGS_ID)) {
            assertEquals(0, db.getCollection(id.physicalName()).countDocuments());
            assertEquals(1, db.getCollection(id.physicalName() + "_v6_bak").countDocuments());
        }
    }
}
