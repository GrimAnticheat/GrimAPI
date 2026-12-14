package ac.grim.grimac.api.storage.config;

import ac.grim.grimac.api.storage.backend.BackendConfig;
import ac.grim.grimac.api.storage.category.Category;
import org.jetbrains.annotations.ApiStatus;
import org.jetbrains.annotations.Nullable;

import java.util.List;
import java.util.Map;

/**
 * Input contract for building a {@code DataStore}. Platform-agnostic — the
 * host assembles an instance from whatever config source it has (a YAML file,
 * an in-code builder, a database, …) and hands it to the storage wiring.
 * <p>
 * {@code routing} maps each category to a backend id; {@code backends} holds
 * the per-backend {@link BackendConfig} the matching {@code BackendProvider}
 * produced from its own settings source. {@code blobBackend} selects the
 * optional streaming {@link ac.grim.grimac.api.storage.blob.BlobStore}
 * implementation ({@code "file"} or {@code "none"}/{@code null}).
 */
@ApiStatus.Experimental
public record DataStoreConfig(
        Map<Category<?>, String> routing,
        Map<String, BackendConfig> backends,
        SessionConfig session,
        OwnershipConfig ownership,
        WritePathConfig writePath,
        Map<Category<?>, RetentionRule> retention,
        MigrationConfig migration,
        List<String> nameResolutionChain,
        HistoryConfig history,
        String serverName,
        @Nullable String blobBackend,
        RetentionRule blobRetention,
        long maxBlobBytes) {

    public DataStoreConfig {
        routing = routing == null ? Map.of() : Map.copyOf(routing);
        backends = backends == null ? Map.of() : Map.copyOf(backends);
        session = session == null ? SessionConfig.defaults() : session;
        ownership = ownership == null ? OwnershipConfig.defaults() : ownership;
        writePath = writePath == null ? WritePathConfig.defaults() : writePath;
        retention = retention == null ? Map.of() : Map.copyOf(retention);
        migration = migration == null ? MigrationConfig.defaults() : migration;
        nameResolutionChain = nameResolutionChain == null ? List.of() : List.copyOf(nameResolutionChain);
        history = history == null ? HistoryConfig.defaults() : history;
        serverName = serverName == null ? "Unknown" : serverName;
        if (maxBlobBytes < 0) throw new IllegalArgumentException("max-blob-bytes must be non-negative");
        blobRetention = blobRetention == null ? RetentionRule.DISABLED : blobRetention;
        blobBackend = (blobBackend == null || blobBackend.isBlank() || "none".equals(blobBackend)) ? null : blobBackend;
    }

    public DataStoreConfig(
            Map<Category<?>, String> routing, Map<String, BackendConfig> backends,
            SessionConfig session, OwnershipConfig ownership, WritePathConfig writePath,
            Map<Category<?>, RetentionRule> retention, MigrationConfig migration,
            List<String> nameResolutionChain, HistoryConfig history, String serverName,
            @Nullable String blobBackend) {
        this(routing, backends, session, ownership, writePath, retention, migration,
                nameResolutionChain, history, serverName, blobBackend, RetentionRule.DISABLED, 0L);
    }

    public DataStoreConfig(
            Map<Category<?>, String> routing,
            Map<String, BackendConfig> backends,
            SessionConfig session,
            OwnershipConfig ownership,
            WritePathConfig writePath,
            Map<Category<?>, RetentionRule> retention,
            MigrationConfig migration,
            List<String> nameResolutionChain,
            HistoryConfig history,
            String serverName) {
        this(routing, backends, session, ownership, writePath, retention, migration,
                nameResolutionChain, history, serverName, null);
    }
}
