package ac.grim.grimac.internal.storage.category;

import ac.grim.grimac.api.storage.category.BuiltinStores;
import ac.grim.grimac.api.storage.event.CheckCatalogEvent;
import ac.grim.grimac.api.storage.event.PlayerIdentityEvent;
import ac.grim.grimac.api.storage.event.ServerInstanceEvent;
import ac.grim.grimac.api.storage.event.ServerStartupEvent;
import ac.grim.grimac.api.storage.event.SessionEvent;
import ac.grim.grimac.api.storage.event.VerboseSchemaEvent;
import ac.grim.grimac.api.storage.event.ViolationEvent;
import ac.grim.grimac.api.storage.kind.Entity;
import ac.grim.grimac.api.storage.kind.EventStream;
import ac.grim.grimac.api.storage.kind.IndexSpec;
import ac.grim.grimac.api.storage.kind.KeyValueScoped;
import ac.grim.grimac.api.storage.model.CheckCatalogRecord;
import ac.grim.grimac.api.storage.model.PlayerIdentity;
import ac.grim.grimac.api.storage.model.ServerInstanceRecord;
import ac.grim.grimac.api.storage.model.ServerStartupRecord;
import ac.grim.grimac.api.storage.model.SessionRecord;
import ac.grim.grimac.api.storage.model.SettingScope;
import ac.grim.grimac.api.storage.model.VerboseSchemaRecord;
import ac.grim.grimac.api.storage.model.ViolationRecord;
import ac.grim.grimac.internal.storage.codec.MethodHandleCodecFactory;
import org.jetbrains.annotations.ApiStatus;
import org.jetbrains.annotations.NotNull;

import java.util.UUID;

/**
 * Convenience accessors for built-in {@link ac.grim.grimac.api.storage.kind.DataKind}
 * definitions, delegating to {@link BuiltinStores} and eagerly installing
 * {@link MethodHandleCodecFactory}.
 */
@ApiStatus.Internal
public final class V2BuiltinKinds {

    static {
        MethodHandleCodecFactory.installAsDefaultProvider();
    }

    private V2BuiltinKinds() {}

    public static @NotNull EventStream<ViolationEvent, ViolationRecord> violations() {
        return BuiltinStores.VIOLATIONS.kind();
    }

    public static @NotNull Entity<UUID, SessionEvent, SessionRecord> sessions() {
        return BuiltinStores.SESSIONS.kind();
    }

    public static @NotNull Entity<UUID, PlayerIdentityEvent, PlayerIdentity> players() {
        return BuiltinStores.PLAYER_IDENTITIES.kind();
    }

    public static @NotNull Entity<String, CheckCatalogEvent, CheckCatalogRecord> checks() {
        return BuiltinStores.CHECK_CATALOG.kind();
    }

    public static @NotNull Entity<String, VerboseSchemaEvent, VerboseSchemaRecord> verboseSchemas() {
        return BuiltinStores.VERBOSE_SCHEMAS.kind();
    }

    public static @NotNull Entity<UUID, ServerStartupEvent, ServerStartupRecord> serverStartups() {
        return BuiltinStores.SERVER_STARTUPS.kind();
    }

    public static @NotNull KeyValueScoped<SettingScope, byte[]> settings() {
        return BuiltinStores.SETTINGS.kind();
    }

    public static @NotNull Entity<UUID, ServerInstanceEvent, ServerInstanceRecord> instances() {
        return Entity.<UUID, ServerInstanceEvent, ServerInstanceRecord>builder()
            .name("server_instances")
            .event(ServerInstanceEvent.class, ServerInstanceEvent::new)
            .record(ServerInstanceRecord.class)
            .codec(MethodHandleCodecFactory.get().create(ServerInstanceRecord.class))
            .eventToRecord(V2BuiltinKinds::instanceEventToRecord)
            .id(UUID.class, ServerInstanceRecord::instanceId)
            .secondaryIndex(IndexSpec.of("by_server_name", "server_name"))
            .build();
    }

    static @NotNull ServerInstanceRecord instanceEventToRecord(@NotNull ServerInstanceEvent e) {
        UUID id = e.instanceId();
        String name = e.serverName();
        if (id == null) throw new IllegalStateException("ServerInstanceEvent.instanceId must be set before submit");
        if (name == null) throw new IllegalStateException("ServerInstanceEvent.serverName must be set before submit");
        return new ServerInstanceRecord(
            id, name, e.startedEpochMs(), e.lastHeartbeatEpochMs(),
            e.hostname(), e.grimVersion(), e.drainMode());
    }
}
