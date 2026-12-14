package ac.grim.grimac.internal.storage.backend.sqlite;

import ac.grim.grimac.api.storage.backend.BackendConfig;
import ac.grim.grimac.api.storage.backend.BackendContext;
import ac.grim.grimac.api.storage.backend.KindAdapter;
import ac.grim.grimac.api.storage.backend.StorageEventHandler;
import ac.grim.grimac.api.storage.category.BuiltinStores;
import ac.grim.grimac.api.storage.config.TableNames;
import ac.grim.grimac.api.storage.event.PlayerIdentityEvent;
import ac.grim.grimac.api.storage.event.SessionEvent;
import ac.grim.grimac.api.storage.event.SettingEvent;
import ac.grim.grimac.api.storage.event.ViolationEvent;
import ac.grim.grimac.api.storage.kind.Entity;
import ac.grim.grimac.api.storage.kind.EventStream;
import ac.grim.grimac.api.storage.kind.KeyValueEvent;
import ac.grim.grimac.api.storage.kind.KeyValueScoped;
import ac.grim.grimac.api.storage.model.PlayerIdentity;
import ac.grim.grimac.api.storage.model.SessionRecord;
import ac.grim.grimac.api.storage.model.SettingScope;
import ac.grim.grimac.api.storage.model.VerboseFormat;
import ac.grim.grimac.api.storage.model.ViolationRecord;
import ac.grim.grimac.api.storage.query.Page;
import ac.grim.grimac.internal.storage.backend.sql.v2.dialect.SqliteDialect;
import ac.grim.grimac.internal.storage.backend.sqlite.v2.SqliteBackend;
import ac.grim.grimac.internal.storage.util.UuidV7;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.file.Path;
import java.util.Optional;
import java.util.UUID;
import java.util.logging.Logger;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Parameterised round-trip for {@link SqliteBackend} under both modern (3.35+)
 * and legacy pre-3.24 ({@code INSERT OR IGNORE} + {@code UPDATE}) dialects.
 */
class SqliteBackendDialectTest {

    private enum DialectMode {
        MODERN(SqliteDialect.forEngineVersion("3.45.0")),
        LEGACY(SqliteDialect.forEngineVersion("3.7.2"));

        final SqliteDialect dialect;
        DialectMode(SqliteDialect d) { this.dialect = d; }
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    @ParameterizedTest(name = "{0}")
    @EnumSource(DialectMode.class)
    void roundTripIdentitySessionSettingsAndViolations(DialectMode mode, @TempDir Path dir) throws Exception {
        SqliteBackendConfig cfg = new SqliteBackendConfig(
                mode.name().toLowerCase() + ".db", "WAL", "NORMAL", 5000, 1000, 32, TableNames.DEFAULTS);
        SqliteBackend backend = new SqliteBackend(cfg, mode.dialect);
        Logger logger = Logger.getLogger("SqliteBackendDialectTest-" + mode);
        backend.init(new BackendContext() {
            @Override public BackendConfig config() { return cfg; }
            @Override public Logger logger() { return logger; }
            @Override public Path dataDirectory() { return dir; }
        });
        try {
            KindAdapter<Entity<?, ?, ?>> entities = (KindAdapter) backend.adapterFor(BuiltinStores.SESSIONS.kind()).orElseThrow();
            KindAdapter<EventStream<?, ?>> streams = (KindAdapter) backend.adapterFor(BuiltinStores.VIOLATIONS.kind()).orElseThrow();
            KindAdapter<KeyValueScoped<?, ?>> kvs = (KindAdapter) backend.adapterFor(BuiltinStores.SETTINGS.kind()).orElseThrow();

            entities.ensureStore(BuiltinStores.PLAYER_IDENTITIES_ID, BuiltinStores.PLAYER_IDENTITIES.kind());
            entities.ensureStore(BuiltinStores.SESSIONS_ID, BuiltinStores.SESSIONS.kind());
            streams.ensureStore(BuiltinStores.VIOLATIONS_ID, BuiltinStores.VIOLATIONS.kind());
            kvs.ensureStore(BuiltinStores.SETTINGS_ID, BuiltinStores.SETTINGS.kind());

            UUID player = UUID.randomUUID();
            UUID session = UUID.randomUUID();

            StorageEventHandler<PlayerIdentityEvent> idHandler = entities.writeHandler(
                    BuiltinStores.PLAYER_IDENTITIES_ID, BuiltinStores.PLAYER_IDENTITIES.kind(), BuiltinStores.PLAYER_IDENTITIES);
            idHandler.onEvent(new PlayerIdentityEvent().uuid(player).currentName("OldName")
                    .firstSeenEpochMs(1_000L).lastSeenEpochMs(2_000L), 0, true);
            idHandler.onEvent(new PlayerIdentityEvent().uuid(player).currentName("NewName")
                    .firstSeenEpochMs(1_500L).lastSeenEpochMs(5_000L), 1, true);

            Optional<PlayerIdentity> gotId = entities.execute(BuiltinStores.PLAYER_IDENTITIES_ID,
                    BuiltinStores.PLAYER_IDENTITIES.kind(), BuiltinStores.PLAYER_IDENTITIES.getById(player));
            assertTrue(gotId.isPresent());
            assertEquals("NewName", gotId.get().currentName());
            assertEquals(1_000L, gotId.get().firstSeenEpochMs());
            assertEquals(5_000L, gotId.get().lastSeenEpochMs());

            StorageEventHandler<SessionEvent> sHandler = entities.writeHandler(
                    BuiltinStores.SESSIONS_ID, BuiltinStores.SESSIONS.kind(), BuiltinStores.SESSIONS);
            sHandler.onEvent(new SessionEvent().sessionId(session).playerUuid(player).serverName("srv")
                    .startedEpochMs(10_000L).lastActivityEpochMs(11_000L).clientBrand("vanilla").clientVersion(767), 0, true);
            sHandler.onEvent(new SessionEvent().sessionId(session).playerUuid(player).serverName("srv")
                    .startedEpochMs(10_000L).lastActivityEpochMs(15_000L).closedAtEpochMs(15_000L)
                    .clientBrand("fabric").clientVersion(767), 1, true);

            Optional<SessionRecord> gotSession = entities.execute(BuiltinStores.SESSIONS_ID,
                    BuiltinStores.SESSIONS.kind(), BuiltinStores.SESSIONS.getById(session));
            assertTrue(gotSession.isPresent());
            assertEquals(15_000L, gotSession.get().closedAtEpochMs());
            assertEquals("fabric", gotSession.get().clientBrand());

            StorageEventHandler<KeyValueEvent<SettingScope, byte[]>> setHandler = kvs.writeHandler(
                    BuiltinStores.SETTINGS_ID, BuiltinStores.SETTINGS.kind(), BuiltinStores.SETTINGS);
            setHandler.onEvent(new SettingEvent().scope(SettingScope.PLAYER).scopeKey(player.toString())
                    .key("alerts").value(new byte[]{1}).updatedEpochMs(100L), 0, true);
            setHandler.onEvent(new SettingEvent().scope(SettingScope.PLAYER).scopeKey(player.toString())
                    .key("alerts").value(new byte[]{0}).updatedEpochMs(200L), 1, true);

            Optional<byte[]> setting = kvs.execute(BuiltinStores.SETTINGS_ID, BuiltinStores.SETTINGS.kind(),
                    BuiltinStores.SETTINGS.get(SettingScope.PLAYER, player.toString(), "alerts"));
            assertTrue(setting.isPresent());
            assertArrayEquals(new byte[]{0}, setting.get());

            StorageEventHandler<ViolationEvent> vHandler = streams.writeHandler(
                    BuiltinStores.VIOLATIONS_ID, BuiltinStores.VIOLATIONS.kind(), BuiltinStores.VIOLATIONS);
            vHandler.onEvent(new ViolationEvent().id(UuidV7.next()).sessionId(session).playerUuid(player)
                    .checkId(3).vl(2.5).occurredEpochMs(12_000L).verbose("v1").verboseFormat(VerboseFormat.TEXT), 0, true);

            Page<ViolationRecord> vPage = streams.execute(BuiltinStores.VIOLATIONS_ID, BuiltinStores.VIOLATIONS.kind(),
                    BuiltinStores.VIOLATIONS.page("session_id", session, null, 10));
            assertEquals(1, vPage.items().size());
            assertEquals("v1", vPage.items().get(0).verbose());
        } finally {
            backend.close();
        }
    }
}
