package ac.grim.grimac.internal.storage.history;

import ac.grim.grimac.api.storage.DataStore;
import ac.grim.grimac.api.storage.category.BuiltinStores;
import ac.grim.grimac.api.storage.category.Category;
import ac.grim.grimac.api.storage.category.EventStreamCategory;
import ac.grim.grimac.api.storage.event.ServerStartupEvent;
import ac.grim.grimac.api.storage.event.ViolationEvent;
import ac.grim.grimac.api.storage.history.CheckBucket;
import ac.grim.grimac.api.storage.history.CheckCount;
import ac.grim.grimac.api.storage.history.HistoryService;
import ac.grim.grimac.api.storage.history.SessionDetail;
import ac.grim.grimac.api.storage.history.SessionSummary;
import ac.grim.grimac.api.storage.history.ViolationEntry;
import ac.grim.grimac.api.storage.kind.ops.EntityOps;
import ac.grim.grimac.api.storage.model.ServerStartupRecord;
import ac.grim.grimac.api.storage.model.SessionRecord;
import ac.grim.grimac.api.storage.model.VerboseFormat;
import ac.grim.grimac.api.storage.model.ViolationRecord;
import ac.grim.grimac.api.storage.query.Cursor;
import ac.grim.grimac.api.storage.query.Page;
import ac.grim.grimac.api.storage.verbose.Verbose;
import ac.grim.grimac.api.storage.verbose.VerboseBuf;
import ac.grim.grimac.api.storage.verbose.VerboseFormatter;
import ac.grim.grimac.api.storage.verbose.VerboseRenderContext;
import ac.grim.grimac.api.storage.verbose.VerboseSchema;
import ac.grim.grimac.api.storage.verbose.VerboseSink;
import ac.grim.grimac.internal.storage.checks.CheckRegistry;
import ac.grim.grimac.internal.storage.instance.StartupLiveness;
import ac.grim.grimac.internal.storage.verbose.GenericVerboseReader;
import ac.grim.grimac.internal.storage.verbose.VerboseManifest;
import ac.grim.grimac.internal.storage.verbose.VerboseRegistry;
import org.jetbrains.annotations.ApiStatus;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;

/**
 * {@link HistoryService} implementation backed by {@link DataStore#execute}
 * and {@link BuiltinStores}.
 */
@ApiStatus.Internal
public final class HistoryServiceImpl implements HistoryService {

    private final DataStore store;
    private final CheckRegistry checks;
    private final int defaultPageSize;
    private final long defaultGroupIntervalMs;
    private volatile @NotNull EventStreamCategory<ViolationEvent, ViolationRecord> violationsCategory = BuiltinStores.VIOLATIONS;
    private volatile @Nullable Category<ServerStartupEvent> startupsCategory;
    private volatile @Nullable VerboseRegistry verboseRegistry;
    private volatile StartupLiveness startupLiveness = startup -> !startup.isClosed();
    private final Map<UUID, ServerStartupRecord> startupCache = new ConcurrentHashMap<>();
    private final Map<UUID, CachedManifest> verboseManifestCache = new ConcurrentHashMap<>();

    public HistoryServiceImpl(@NotNull DataStore store, @NotNull CheckRegistry checks,
                              int defaultPageSize, long defaultGroupIntervalMs) {
        this.store = store;
        this.checks = checks;
        this.defaultPageSize = defaultPageSize;
        this.defaultGroupIntervalMs = defaultGroupIntervalMs;
    }

    public HistoryServiceImpl(@NotNull DataStore store, @NotNull CheckRegistry checks,
                              int defaultPageSize, long defaultGroupIntervalMs,
                              @Nullable VerboseRegistry verboseRegistry) {
        this(store, checks, defaultPageSize, defaultGroupIntervalMs);
        this.verboseRegistry = verboseRegistry;
    }

    public HistoryServiceImpl withV2Violations(@NotNull EventStreamCategory<ViolationEvent, ViolationRecord> v2) {
        this.violationsCategory = v2;
        return this;
    }

    public HistoryServiceImpl withV2Startups(@NotNull Category<ServerStartupEvent> v2) {
        this.startupsCategory = v2;
        return this;
    }

    public HistoryServiceImpl withVerboseRegistry(@NotNull VerboseRegistry registry) {
        this.verboseRegistry = registry;
        return this;
    }

    public HistoryServiceImpl withStartupLiveness(@NotNull StartupLiveness startupLiveness) {
        this.startupLiveness = startupLiveness;
        return this;
    }

    @Override
    public @NotNull CompletionStage<@NotNull Page<SessionSummary>> listSessions(
            @NotNull UUID player, @Nullable Cursor cursor, int pageSize) {
        int ps = pageSize > 0 ? pageSize : defaultPageSize;
        return countSessions(player).thenCompose(total ->
                store.execute(BuiltinStores.SESSIONS.findByIndex("by_player_started", player, cursor, ps))
                        .thenCompose(p -> toSummaryPage(p, total, 0)));
    }

    public @NotNull CompletionStage<@NotNull Page<SessionSummary>> listSessionsPaged(
            @NotNull UUID player, int pageIndex1Based, int pageSize) {
        int ps = pageSize > 0 ? pageSize : defaultPageSize;
        int page = Math.max(1, pageIndex1Based);
        return countSessions(player).thenCompose(total -> {
            long sessionsBefore = (long) (page - 1) * ps;
            if (sessionsBefore >= total) {
                return CompletableFuture.completedStage(new Page<>(List.of(), null));
            }
            return advanceCursor(player, page, ps).thenCompose(cursor ->
                    store.execute(BuiltinStores.SESSIONS.findByIndex("by_player_started", player, cursor, ps))
                            .thenCompose(p -> toSummaryPage(p, total, sessionsBefore)));
        });
    }

    private CompletionStage<Cursor> advanceCursor(UUID player, int pageIndex1Based, int pageSize) {
        if (pageIndex1Based <= 1) return CompletableFuture.completedStage(null);
        CompletionStage<Cursor> cur = CompletableFuture.completedStage(null);
        for (int i = 1; i < pageIndex1Based; i++) {
            cur = cur.thenCompose(c ->
                    store.execute(BuiltinStores.SESSIONS.findByIndex("by_player_started", player, c, pageSize))
                            .thenApply(Page::nextCursor));
        }
        return cur;
    }

    private CompletionStage<Page<SessionSummary>> toSummaryPage(Page<SessionRecord> page, long total, long sessionsBefore) {
        List<SessionRecord> sessions = page.items();
        if (sessions.isEmpty()) {
            return CompletableFuture.completedFuture(new Page<>(List.of(), page.nextCursor()));
        }
        return resolveStartups(sessions).thenCompose(startups ->
                toSummaryPageBatched(violationsCategory, sessions, startups, page.nextCursor(), total, sessionsBefore));
    }

    private CompletionStage<Page<SessionSummary>> toSummaryPageBatched(
            @NotNull EventStreamCategory<ViolationEvent, ViolationRecord> violations,
            @NotNull List<SessionRecord> sessions,
            @NotNull Map<UUID, ServerStartupRecord> startups,
            @Nullable Cursor nextCursor,
            long total,
            long sessionsBefore) {
        List<UUID> sessionIds = new ArrayList<>(sessions.size());
        for (SessionRecord s : sessions) sessionIds.add(s.sessionId());

        return store.execute(violations.countMany("session_id", sessionIds)).thenCompose(countsById -> {
            SessionSummary[] out = new SessionSummary[sessions.size()];
            @SuppressWarnings("unchecked")
            CompletionStage<Long>[] uniqueStages = new CompletionStage[sessions.size()];
            for (int i = 0; i < sessions.size(); i++) {
                UUID sid = sessions.get(i).sessionId();
                uniqueStages[i] = store.execute(violations.countDistinct("session_id", sid, "check_id"));
            }
            CompletionStage<Void> all = CompletableFuture.completedStage(null);
            for (int i = 0; i < sessions.size(); i++) {
                SessionRecord s = sessions.get(i);
                int ordinal = (int) (total - sessionsBefore - i);
                int slot = i;
                long violationCount = countsById.getOrDefault(s.sessionId(), 0L);
                CompletionStage<Long> uniqueStage = uniqueStages[i];
                all = all.thenCombine(uniqueStage, (v, unique) -> {
                    out[slot] = toSummary(s, startupOf(startups, s), ordinal, violationCount, unique.intValue());
                    return null;
                });
            }
            return all.thenApply(v -> new Page<>(List.of(out), nextCursor));
        });
    }

    private static @Nullable ServerStartupRecord startupOf(@NotNull Map<UUID, ServerStartupRecord> startups,
                                                           @NotNull SessionRecord s) {
        return s.startupId() == null ? null : startups.get(s.startupId());
    }

    private SessionSummary toSummary(
            SessionRecord s,
            @Nullable ServerStartupRecord startup,
            int ordinal,
            long violationCount,
            int uniqueCheckCount) {
        s = withDerivedCrashClose(s, startup);
        return new SessionSummary(
                s.sessionId(), s.playerUuid(), ordinal,
                s.startedEpochMs(), s.lastActivityEpochMs(), s.closedAtEpochMs(),
                grimVersion(s, startup), serverName(s, startup), s.clientVersion(), s.clientBrand(),
                violationCount, uniqueCheckCount);
    }

    @Override
    public @NotNull CompletionStage<@Nullable SessionDetail> getSessionDetail(
            @NotNull UUID player, @NotNull UUID sessionId) {
        return store.execute(BuiltinStores.SESSIONS.getById(sessionId))
                .thenCompose(opt -> {
                    if (opt.isEmpty()) return CompletableFuture.completedStage(null);
                    SessionRecord s = opt.get();
                    if (!s.playerUuid().equals(player)) return CompletableFuture.completedStage(null);
                    return resolveStartup(s).thenCompose(startup ->
                            store.execute(violationsCategory.page("session_id", sessionId, null, 10_000))
                                    .thenApply(vPage -> toDetail(s, startup, vPage.items(), 0)));
                });
    }

    public @NotNull CompletionStage<@Nullable SessionDetail> getSessionDetailByOrdinal(
            @NotNull UUID player, int sessionOrdinal) {
        if (sessionOrdinal < 1) return CompletableFuture.completedStage(null);
        return countSessions(player).thenCompose(total -> {
            if (sessionOrdinal > total) return CompletableFuture.completedStage(null);
            long descIndex = total - sessionOrdinal;
            int pageSize = Math.max(1, defaultPageSize);
            int pageIndex = (int) (descIndex / pageSize) + 1;
            int inPage = (int) (descIndex % pageSize);
            return advanceCursor(player, pageIndex, pageSize).thenCompose(cursor ->
                    store.execute(BuiltinStores.SESSIONS.findByIndex("by_player_started", player, cursor, pageSize))
                            .thenCompose(p -> {
                                if (inPage >= p.items().size()) return CompletableFuture.completedStage(null);
                                SessionRecord s = p.items().get(inPage);
                                return resolveStartup(s).thenCompose(startup ->
                                        store.execute(violationsCategory.page("session_id", s.sessionId(), null, 10_000))
                                                .thenApply(vPage -> toDetail(s, startup, vPage.items(), sessionOrdinal)));
                            }));
        });
    }

    @Override
    public @NotNull CompletionStage<@NotNull Long> countSessions(@NotNull UUID player) {
        return store.execute(BuiltinStores.SESSIONS.countByIndex("by_player_started", player));
    }

    private SessionDetail toDetail(
            SessionRecord s,
            @Nullable ServerStartupRecord startup,
            List<ViolationRecord> violations,
            int sessionOrdinal) {
        long bucketSize = Math.max(1, defaultGroupIntervalMs);
        long start = s.startedEpochMs();

        List<ViolationEntry> entries = new ArrayList<>(violations.size());
        Map<Long, Map<Integer, Integer>> bucketCounts = new LinkedHashMap<>();
        Set<Integer> uniqueChecks = new LinkedHashSet<>();
        for (ViolationRecord v : violations) {
            long offset = v.occurredEpochMs() - start;
            String display = checks.displayFor(v.checkId())
                    .orElseGet(() -> checks.stableKeyFor(v.checkId()).orElse("check#" + v.checkId()));
            String stable = checks.stableKeyFor(v.checkId()).orElse("check#" + v.checkId());
            String description = checks.descriptionFor(v.checkId()).orElse("");
            entries.add(new ViolationEntry(
                    v.checkId(), stable, display, description,
                    offset, v.vl(), renderVerbose(
                            v.verboseData(),
                            v.verboseFormat(),
                            startup,
                            v.checkId(),
                            new VerboseRenderContext(s.clientVersion(), serverVersion(s, startup))),
                    v.verboseFormat()));

            long bucket = offset / bucketSize;
            bucketCounts.computeIfAbsent(bucket, k -> new LinkedHashMap<>())
                    .merge(v.checkId(), 1, Integer::sum);
            uniqueChecks.add(v.checkId());
        }

        List<CheckBucket> buckets = new ArrayList<>(bucketCounts.size());
        for (Map.Entry<Long, Map<Integer, Integer>> e : bucketCounts.entrySet()) {
            long bucketStart = e.getKey() * bucketSize;
            List<CheckCount> counts = new ArrayList<>(e.getValue().size());
            for (Map.Entry<Integer, Integer> cc : e.getValue().entrySet()) {
                String display = checks.displayFor(cc.getKey())
                        .orElseGet(() -> checks.stableKeyFor(cc.getKey()).orElse("check#" + cc.getKey()));
                String stable = checks.stableKeyFor(cc.getKey()).orElse("check#" + cc.getKey());
                String description = checks.descriptionFor(cc.getKey()).orElse("");
                counts.add(new CheckCount(cc.getKey(), stable, display, description, cc.getValue()));
            }
            buckets.add(new CheckBucket(bucketStart, counts));
        }

        return new SessionDetail(
                s.sessionId(), s.playerUuid(), sessionOrdinal,
                s.startedEpochMs(), s.lastActivityEpochMs(),
                grimVersion(s, startup), serverName(s, startup), s.clientVersion(), s.clientBrand(),
                bucketSize, uniqueChecks.size(), buckets, entries);
    }

    @SuppressWarnings("unchecked")
    private CompletionStage<Map<UUID, ServerStartupRecord>> resolveStartups(@NotNull List<SessionRecord> sessions) {
        Category<ServerStartupEvent> cat = this.startupsCategory;
        if (cat == null) return CompletableFuture.completedStage(Map.of());

        LinkedHashSet<UUID> missing = new LinkedHashSet<>();
        Map<UUID, ServerStartupRecord> resolved = new HashMap<>();
        for (SessionRecord s : sessions) {
            UUID id = s.startupId();
            if (id == null) continue;
            ServerStartupRecord cached = startupCache.get(id);
            if (cached != null && cached.isClosed()) {
                resolved.put(id, cached);
            } else {
                missing.add(id);
            }
        }
        if (missing.isEmpty()) return CompletableFuture.completedStage(resolved);

        CompletionStage<List<ServerStartupRecord>> fetched =
                (CompletionStage<List<ServerStartupRecord>>) (CompletionStage<?>)
                        store.execute(new EntityOps.GetManyOp<>(cat, missing));
        return fetched.thenApply(rows -> {
            for (ServerStartupRecord row : rows) {
                startupCache.put(row.startupId(), row);
                resolved.put(row.startupId(), row);
            }
            return resolved;
        });
    }

    private CompletionStage<@Nullable ServerStartupRecord> resolveStartup(@NotNull SessionRecord session) {
        UUID startupId = session.startupId();
        if (startupId == null || startupsCategory == null) return CompletableFuture.completedStage(null);
        ServerStartupRecord cached = startupCache.get(startupId);
        if (cached != null && cached.isClosed()) return CompletableFuture.completedStage(cached);
        return resolveStartups(List.of(session)).thenApply(map -> map.get(startupId));
    }

    private SessionRecord withDerivedCrashClose(
            @NotNull SessionRecord session,
            @Nullable ServerStartupRecord startup) {
        if (session.isClosed() || startup == null || startupLiveness.isAlive(startup)) return session;
        return new SessionRecord(
                session.sessionId(), session.playerUuid(), session.serverName(), session.startedEpochMs(),
                session.lastActivityEpochMs(), session.lastActivityEpochMs(), session.grimVersion(),
                session.clientBrand(), session.clientVersion(), session.serverVersionString(), session.instanceId(),
                session.startupId());
    }

    private static @Nullable String serverName(@NotNull SessionRecord session, @Nullable ServerStartupRecord startup) {
        return startup != null ? startup.serverName() : session.serverName();
    }

    private static @Nullable String grimVersion(@NotNull SessionRecord session, @Nullable ServerStartupRecord startup) {
        return startup != null ? startup.grimVersion() : session.grimVersion();
    }

    private static @Nullable String serverVersion(@NotNull SessionRecord session, @Nullable ServerStartupRecord startup) {
        String startupVersion = startup == null ? null : startup.serverVersionString();
        return startupVersion != null ? startupVersion : session.serverVersionString();
    }

    @Nullable String renderVerbose(
            @Nullable byte[] verboseData,
            @NotNull VerboseFormat verboseFormat,
            @Nullable ServerStartupRecord startup,
            int checkId,
            @NotNull VerboseRenderContext ctx) {
        if (verboseData == null || verboseData.length == 0) return null;
        if (verboseFormat == VerboseFormat.TEXT) return renderText(verboseData);
        VerboseManifest.Decoded manifest = startup == null ? null : decodedManifest(startup);
        if (manifest == null) return renderText(verboseData);

        int version = manifest.codecVersionOrText(checkId);
        if (!manifest.supported() || version <= 0) return renderText(verboseData);

        int flavor = manifest.flavor();
        VerboseRegistry registry = this.verboseRegistry;
        if (registry != null) {
            VerboseFormatter formatter = safeFormatter(registry, flavor, checkId, version);
            if (formatter != null) {
                try {
                    StringBuilder rendered = new StringBuilder();
                    formatter.render(VerboseBuf.wrap(verboseData), ctx, VerboseSink.into(rendered));
                    return rendered.toString();
                } catch (Throwable ignored) {
                    return placeholder(verboseData, version, "decode failed");
                }
            }

            VerboseSchema.Layout layout = safeLayout(registry, flavor, checkId, version);
            if (layout != null) {
                String template = layout.template();
                if (template != null) {
                    String rendered = Verbose.renderStored(template, verboseData, ctx);
                    if (rendered != null) return rendered;
                }
                try {
                    StringBuilder rendered = new StringBuilder();
                    GenericVerboseReader.render(layout, VerboseBuf.wrap(verboseData), ctx, VerboseSink.into(rendered));
                    return rendered.toString();
                } catch (GenericVerboseReader.UnderflowException | RuntimeException ignored) {
                    return placeholder(verboseData, version, "decode failed");
                }
            }
        }
        return placeholder(verboseData, version, "schema unavailable");
    }

    private @Nullable VerboseManifest.Decoded decodedManifest(@NotNull ServerStartupRecord startup) {
        byte[] manifest = startup.verboseManifest();
        if (manifest == null || manifest.length == 0) return null;
        int manifestHash = Arrays.hashCode(manifest);
        CachedManifest cached = verboseManifestCache.get(startup.startupId());
        if (cached != null && cached.manifestHash() == manifestHash) return cached.decoded();
        VerboseManifest.Decoded decoded;
        try {
            decoded = VerboseManifest.decode(manifest);
        } catch (RuntimeException e) {
            decoded = new VerboseManifest.Decoded(0, VerboseManifest.FLAVOR_UNKNOWN, Map.of(), false);
        }
        verboseManifestCache.put(startup.startupId(), new CachedManifest(manifestHash, decoded));
        return decoded;
    }

    private record CachedManifest(int manifestHash, @NotNull VerboseManifest.Decoded decoded) {}

    private static @Nullable VerboseFormatter safeFormatter(
            @NotNull VerboseRegistry registry, int flavor, int checkId, int version) {
        try {
            return registry.codeFormatter(flavor, checkId, version);
        } catch (RuntimeException e) {
            return null;
        }
    }

    private static @Nullable VerboseSchema.Layout safeLayout(
            @NotNull VerboseRegistry registry, int flavor, int checkId, int version) {
        try {
            return registry.layout(flavor, checkId, version);
        } catch (RuntimeException e) {
            return null;
        }
    }

    private static @NotNull String renderText(byte @NotNull [] verboseData) {
        return new String(verboseData, StandardCharsets.UTF_8);
    }

    private static @NotNull String placeholder(byte @NotNull [] verboseData, int version, @NotNull String reason) {
        return "[binary verbose v" + version + ", " + reason + "] " + hex(verboseData);
    }

    private static @NotNull String hex(byte @NotNull [] bytes) {
        char[] out = new char[2 + bytes.length * 2];
        out[0] = '0';
        out[1] = 'x';
        char[] digits = "0123456789abcdef".toCharArray();
        int j = 2;
        for (byte b : bytes) {
            out[j++] = digits[(b >>> 4) & 0x0F];
            out[j++] = digits[b & 0x0F];
        }
        return new String(out);
    }
}
