package ac.grim.grimac.internal.storage.migrate;

import ac.grim.grimac.api.storage.backend.Backend;
import ac.grim.grimac.api.storage.backend.BackendException;
import ac.grim.grimac.api.storage.backend.KindAdapter;
import ac.grim.grimac.api.storage.backend.StorageEventHandler;
import ac.grim.grimac.api.storage.category.BuiltinStores;
import ac.grim.grimac.api.storage.event.ViolationEvent;
import ac.grim.grimac.api.storage.kind.Entity;
import ac.grim.grimac.api.storage.kind.EventStream;
import ac.grim.grimac.api.storage.kind.KeyValueScoped;
import ac.grim.grimac.api.storage.model.PlayerIdentity;
import ac.grim.grimac.api.storage.model.SettingScope;
import ac.grim.grimac.api.storage.model.VerboseFormat;
import ac.grim.grimac.api.storage.model.ViolationRecord;
import ac.grim.grimac.api.storage.model.SessionRecord;
import ac.grim.grimac.api.storage.query.Cursor;
import ac.grim.grimac.api.storage.query.Page;
import ac.grim.grimac.internal.storage.core.WriteGuard;
import ac.grim.grimac.internal.storage.checks.CheckRegistry;
import ac.grim.grimac.internal.storage.checks.StableKeyMapping;
import ac.grim.grimac.internal.storage.util.UuidV7;
import org.jetbrains.annotations.ApiStatus;

import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongConsumer;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.logging.Logger;

/**
 * Migrates legacy {@code grim_history_*} v0 tables into a V2 {@link Backend}.
 * Reads old rows in ascending {@code (player_uuid, created_at, id)} order,
 * reconstructs sessions via {@link SessionReconstructor}, and writes through
 * the target backend's V2 {@link KindAdapter}s synchronously on the maintenance worker.
 */
@ApiStatus.Internal
public final class LegacyMigrator {

    private static final SettingScope STATE_SCOPE = SettingScope.SERVER;
    private static final String STATE_SCOPE_KEY = "grim-core";
    private static final String STATE_KEY = "legacy_v0_migration_state";

    public record Result(int sessionsWritten, int violationsWritten, long elapsedMs, boolean resumed, long rowsVerified) {
        public Result(int sessionsWritten, int violationsWritten, long elapsedMs, boolean resumed) {
            this(sessionsWritten, violationsWritten, elapsedMs, resumed, 0L);
        }
    }

    private final V0Reader v0;
    private final Backend target;
    private final CheckRegistry checks;
    private final SessionReconstructor.ClientVersionResolver clientVersionResolver;
    private final long sessionGapMs;
    private final Logger logger;
    private final int chunkSize;

    public LegacyMigrator(V0Reader v0, Backend target, CheckRegistry checks, long sessionGapMs, Logger logger) {
        this(v0, target, checks, s -> -1, sessionGapMs, logger, 1000);
    }

    public LegacyMigrator(V0Reader v0, Backend target, CheckRegistry checks,
                          SessionReconstructor.ClientVersionResolver clientVersionResolver,
                          long sessionGapMs, Logger logger) {
        this(v0, target, checks, clientVersionResolver, sessionGapMs, logger, 1000);
    }

    public LegacyMigrator(V0Reader v0, Backend target, CheckRegistry checks,
                          SessionReconstructor.ClientVersionResolver clientVersionResolver,
                          long sessionGapMs, Logger logger, int chunkSize) {
        this.v0 = v0;
        this.target = target;
        this.checks = checks;
        this.clientVersionResolver = clientVersionResolver;
        this.sessionGapMs = sessionGapMs;
        this.logger = logger;
        if (chunkSize <= 0) throw new IllegalArgumentException("Expected a positive migration chunk size");
        this.chunkSize = chunkSize;
    }

    public Result run(LongConsumer progress) throws BackendException {
        return run(progress, () -> {}, false);
    }

    public Result run(LongConsumer progress, Runnable verifyWrite, boolean deleteSource) throws BackendException {
        return WriteGuard.call(verifyWrite, () -> {
            List<LegacyBatch.Receipt> receipts = new ArrayList<>();
            Result result = migrate(progress, receipts);
            if (!deleteSource) return result;
            long rows = LegacyCleanup.verifyAndDrop(v0, target, clientVersionResolver, receipts);
            return new Result(result.sessionsWritten(), result.violationsWritten(), result.elapsedMs(), result.resumed(), rows);
        });
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private Result migrate(LongConsumer progress, List<LegacyBatch.Receipt> receipts) throws BackendException {
        long start = System.currentTimeMillis();
        try {
            if (!v0.isLegacyStorePresent()) throw new BackendException("Legacy violations table is missing");
        } catch (SQLException e) {
            throw new BackendException("Cannot inspect the legacy source", e);
        }
        KindAdapter<Entity<?, ?, ?>> entityAdapter = (KindAdapter) target.adapterFor(BuiltinStores.SESSIONS.kind())
                .orElseThrow(() -> new BackendException("target backend lacks Entity adapter"));
        KindAdapter<EventStream<?, ?>> streamAdapter = (KindAdapter) target.adapterFor(BuiltinStores.VIOLATIONS.kind())
                .orElseThrow(() -> new BackendException("target backend lacks EventStream adapter"));
        KindAdapter<KeyValueScoped<?, ?>> kvAdapter = (KindAdapter) target.adapterFor(BuiltinStores.SETTINGS.kind())
                .orElseThrow(() -> new BackendException("target backend lacks KeyValueScoped adapter"));

        // The player settings route is optional. Its local table also stores the import checkpoint.
        kvAdapter.ensureStore(BuiltinStores.SETTINGS_ID, BuiltinStores.SETTINGS.kind());
        boolean resumed;
        UUID sourceId;
        long completedId;
        V0Reader.Window window;
        try {
            sourceId = v0.sourceId();
            resumed = readState(kvAdapter, sourceId, receipts);
            completedId = receipts.isEmpty() ? 0L : receipts.get(receipts.size() - 1).highId();
            window = v0.window(completedId);
        } catch (SQLException e) {
            throw new BackendException("Cannot count legacy violations", e);
        }
        if (window.rows() == 0) return new Result(0, 0, System.currentTimeMillis() - start, completedId > 0);
        logger.info(() -> "[grim-datastore] importing " + window.rows() + " legacy rows through ID " + window.highId());
        // Keep the last fully verified ID until all the sessions and identities are durable.
        writeState(kvAdapter, sourceId, receipts, "IMPORTING");

        StorageEventHandler<ViolationEvent> violationWriter = streamAdapter.writeHandler(
                BuiltinStores.VIOLATIONS_ID, BuiltinStores.VIOLATIONS.kind(), BuiltinStores.VIOLATIONS);

        try {
            SessionReconstructor.LookupLens lens = loadLookups();
            SessionReconstructor.CheckIdResolver resolver = (legacyName) -> {
                String stableKey = StableKeyMapping.stableKeyFor(legacyName)
                        .orElseGet(() -> StableKeyMapping.legacyFallback(legacyName));
                return checks.intern(stableKey, legacyName);
            };

            AtomicLong sessionsEmitted = new AtomicLong();
            AtomicLong violationsEmitted = new AtomicLong();
            Map<UUID, long[]> identityAcc = new LinkedHashMap<>();

            SessionReconstructor.Emit emit = (session, violations) -> {
                try {
                    WriteGuard.verify();
                    // Session IDs are stable across retries. Write only missing deterministic event IDs.
                    Map<UUID, ViolationRecord> existing = resumed
                            ? sessionRows(streamAdapter, session.sessionId()) : Map.of();
                    ViolationEvent slot = new ViolationEvent();
                    List<SessionReconstructor.ReconstructedViolation> missing = new ArrayList<>();
                    for (SessionReconstructor.ReconstructedViolation v : violations) {
                        UUID id = UuidV7.fromTimestampMs(v.occurredEpochMs(), v.legacyId());
                        ViolationRecord prior = existing.get(id);
                        if (prior == null) missing.add(v);
                        else if (!prior.playerUuid().equals(v.playerUuid()) || prior.checkId() != v.checkId()
                                || prior.occurredEpochMs() != v.occurredEpochMs() || prior.vl() != v.vl()
                                || prior.verboseFormat() != VerboseFormat.TEXT || !Objects.equals(prior.verbose(), v.verbose())) {
                            throw new BackendException("Conflicting legacy violation " + v.legacyId());
                        }
                    }
                    if (existing.size() + missing.size() != violations.size()) {
                        throw new BackendException("Legacy session changed since the interrupted import");
                    }
                    Optional<SessionRecord> saved = entityAdapter.execute(BuiltinStores.SESSIONS_ID,
                            BuiltinStores.SESSIONS.kind(), BuiltinStores.SESSIONS.getById(session.sessionId()));
                    if (saved.isPresent() && !sameContext(saved.get(), session)) {
                        throw new BackendException("Conflicting legacy session " + session.sessionId());
                    }
                    entityAdapter.execute(BuiltinStores.SESSIONS_ID, BuiltinStores.SESSIONS.kind(),
                            BuiltinStores.SESSIONS.upsert(session));
                    int i = 0;
                    for (SessionReconstructor.ReconstructedViolation v : missing) {
                        slot.reset();
                        slot.id(UuidV7.fromTimestampMs(v.occurredEpochMs(), v.legacyId()))
                                .sessionId(v.sessionId()).playerUuid(v.playerUuid()).checkId(v.checkId())
                                .vl(v.vl()).occurredEpochMs(v.occurredEpochMs())
                                .verbose(v.verbose()).verboseFormat(VerboseFormat.TEXT);
                        violationWriter.onEvent(slot, i, i == missing.size() - 1);
                        i++;
                    }
                    long rows = streamAdapter.execute(BuiltinStores.VIOLATIONS_ID, BuiltinStores.VIOLATIONS.kind(),
                            BuiltinStores.VIOLATIONS.count("session_id", session.sessionId()));
                    if (rows != violations.size()) throw new BackendException("Legacy session failed row verification");
                    sessionsEmitted.incrementAndGet();
                    violationsEmitted.addAndGet(violations.size());
                    progress.accept(violationsEmitted.get());
                    long firstSeen = session.startedEpochMs();
                    long lastSeen = session.lastActivityEpochMs();
                    identityAcc.compute(session.playerUuid(), (k, curr) -> {
                        if (curr == null) return new long[]{firstSeen, lastSeen};
                        return new long[]{Math.min(curr[0], firstSeen), Math.max(curr[1], lastSeen)};
                    });
                } catch (BackendException e) {
                    throw new RuntimeException("failed to write reconstructed session", e);
                }
            };

            SessionReconstructor reconstructor = new SessionReconstructor(
                    sessionGapMs, lens, resolver, clientVersionResolver, emit);

            LegacyBatch batch = new LegacyBatch();
            V0Reader.V0Violation cursor = null;
            while (true) {
                WriteGuard.verify();
                List<V0Reader.V0Violation> chunk = v0.readChunk(completedId, window.highId(), cursor, chunkSize);
                if (chunk.isEmpty()) break;
                for (V0Reader.V0Violation row : chunk) {
                    UUID sessionId = reconstructor.accept(row);
                    batch.add(row.legacyId(), sessionId, lens.checkName(row.checkNameId()), lens.clientVersion(row.clientVersionId()));
                }
                cursor = chunk.get(chunk.size() - 1);
            }
            reconstructor.flush();
            if (violationsEmitted.get() != window.rows() || !window.equals(v0.window(completedId))) {
                throw new BackendException("Legacy source changed or import is incomplete. Source retained.");
            }
            checks.pendingWrites().get(10, TimeUnit.SECONDS);

            for (Map.Entry<UUID, long[]> e : identityAcc.entrySet()) {
                Optional<PlayerIdentity> identity = entityAdapter.execute(BuiltinStores.PLAYER_IDENTITIES_ID,
                        BuiltinStores.PLAYER_IDENTITIES.kind(), BuiltinStores.PLAYER_IDENTITIES.getById(e.getKey()));
                String name = identity.map(PlayerIdentity::currentName).orElse(null);
                entityAdapter.execute(BuiltinStores.PLAYER_IDENTITIES_ID, BuiltinStores.PLAYER_IDENTITIES.kind(),
                        BuiltinStores.PLAYER_IDENTITIES.upsert(
                                new PlayerIdentity(e.getKey(), name, e.getValue()[0], e.getValue()[1])));
            }

            WriteGuard.verify();
            receipts.add(new LegacyBatch.Receipt(window.highId(), batch.finish()));
            writeState(kvAdapter, sourceId, receipts, "VERIFIED");
            long elapsed = System.currentTimeMillis() - start;
            logger.info("[grim-datastore] migration complete: " + sessionsEmitted.get() + " sessions, "
                    + violationsEmitted.get() + " violations in " + elapsed + "ms");
            return new Result((int) sessionsEmitted.get(), (int) violationsEmitted.get(), elapsed, resumed);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new BackendException("Interrupted while waiting for the check catalog", e);
        } catch (ExecutionException | TimeoutException | SQLException | RuntimeException e) {
            throw new BackendException("Legacy migration stopped before completion", e);
        }
    }

    private Map<UUID, ViolationRecord> sessionRows(KindAdapter<EventStream<?, ?>> stream, UUID session)
            throws BackendException {
        Map<UUID, ViolationRecord> rows = new LinkedHashMap<>();
        Cursor cursor = null;
        do {
            Page<ViolationRecord> page = stream.execute(BuiltinStores.VIOLATIONS_ID, BuiltinStores.VIOLATIONS.kind(),
                    BuiltinStores.VIOLATIONS.page("session_id", session, cursor, chunkSize));
            for (ViolationRecord row : page.items()) rows.put(row.id(), row);
            cursor = page.nextCursor();
        } while (cursor != null);
        return rows;
    }

    private SessionReconstructor.LookupLens loadLookups() throws SQLException {
        Map<Integer, String> servers = v0.loadLookup("grim_history_servers", "server_name");
        Map<Integer, String> checkNames = v0.loadLookup("grim_history_check_names", "check_name_string");
        Map<Integer, String> grimVersions = v0.loadLookup("grim_history_versions", "grim_version_string");
        Map<Integer, String> clientBrands = v0.loadLookup("grim_history_client_brands", "client_brand_string");
        Map<Integer, String> clientVersions = v0.loadLookup("grim_history_client_versions", "client_version_string");
        Map<Integer, String> serverVersions = v0.loadLookup("grim_history_server_versions", "server_version_string");
        return new SessionReconstructor.LookupLens() {
            @Override public String server(int id) { return servers.getOrDefault(id, "Unknown"); }
            @Override public String checkName(int id) { return checkNames.getOrDefault(id, "Unknown"); }
            @Override public String grimVersion(int id) { return grimVersions.getOrDefault(id, "unknown"); }
            @Override public String clientBrand(int id) { return clientBrands.getOrDefault(id, "unknown"); }
            @Override public String clientVersion(int id) { return clientVersions.getOrDefault(id, "unknown"); }
            @Override public String serverVersion(int id) { return serverVersions.getOrDefault(id, "unknown"); }
        };
    }

    private static boolean sameContext(SessionRecord prior, SessionRecord session) {
        return prior.playerUuid().equals(session.playerUuid()) && prior.startedEpochMs() == session.startedEpochMs()
                && prior.lastActivityEpochMs() <= session.lastActivityEpochMs()
                && Objects.equals(prior.serverName(), session.serverName())
                && Objects.equals(prior.grimVersion(), session.grimVersion())
                && Objects.equals(prior.clientBrand(), session.clientBrand())
                && prior.clientVersion() == session.clientVersion()
                && Objects.equals(prior.serverVersionString(), session.serverVersionString());
    }

    private boolean readState(KindAdapter<KeyValueScoped<?, ?>> kvAdapter, UUID sourceId,
                              List<LegacyBatch.Receipt> receipts) throws BackendException {
        Optional<byte[]> opt = kvAdapter.execute(BuiltinStores.SETTINGS_ID, BuiltinStores.SETTINGS.kind(),
                BuiltinStores.SETTINGS.get(STATE_SCOPE, STATE_SCOPE_KEY, STATE_KEY));
        if (opt.isEmpty()) return false;
        String[] parts = new String(opt.get(), StandardCharsets.UTF_8).split("\\|", -1);
        // Older checkpoints tracked the maximum ID seen, which could skip whole players.
        if (parts.length < 2 || !sourceId.toString().equals(parts[0])
                || !("VERIFIED".equals(parts[1]) || "IMPORTING".equals(parts[1]))) {
            throw new BackendException("Legacy source changed or checkpoint is unverified. Reconcile the existing import first.");
        }
        try {
            long last = 0;
            for (int i = 2; i < parts.length; i++) {
                String[] pair = parts[i].split(":", 2);
                long highId = Long.parseLong(pair[0]);
                if (pair.length != 2 || highId <= last || pair[1].length() != 64) {
                    throw new BackendException("Malformed legacy migration checkpoint");
                }
                receipts.add(new LegacyBatch.Receipt(highId, pair[1]));
                last = highId;
            }
        } catch (NumberFormatException e) {
            throw new BackendException("Malformed legacy migration checkpoint", e);
        }
        return "IMPORTING".equals(parts[1]);
    }

    private void writeState(KindAdapter<KeyValueScoped<?, ?>> kvAdapter, UUID sourceId,
                            List<LegacyBatch.Receipt> receipts, String state) throws BackendException {
        StringBuilder packed = new StringBuilder().append(sourceId).append('|').append(state);
        for (LegacyBatch.Receipt receipt : receipts) {
            packed.append('|').append(receipt.highId()).append(':').append(receipt.digest());
        }
        WriteGuard.verify();
        kvAdapter.execute(BuiltinStores.SETTINGS_ID, BuiltinStores.SETTINGS.kind(),
                BuiltinStores.SETTINGS.put(STATE_SCOPE, STATE_SCOPE_KEY, STATE_KEY,
                        packed.toString().getBytes(StandardCharsets.UTF_8)));
    }
}
