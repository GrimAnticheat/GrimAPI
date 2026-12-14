package ac.grim.grimac.internal.storage.checks;

import ac.grim.grimac.api.storage.backend.Backend;
import ac.grim.grimac.api.storage.check.CheckCatalogRepairResult;
import ac.grim.grimac.api.storage.check.CheckCatalogRow;
import ac.grim.grimac.internal.storage.copy.BackendToBackendCopier;
import org.junit.jupiter.api.Test;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.params.ScanParams;
import redis.clients.jedis.resps.ScanResult;

import java.net.URL;
import java.net.URLClassLoader;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class CheckCatalogRepairRunnerTest {

    @Test
    void sqlOnlyInstallationCanInspectMaintenanceMethods() throws Exception {
        URL[] sources = {
                Backend.class.getProtectionDomain().getCodeSource().getLocation(),
                CheckCatalogRepairRunner.class.getProtectionDomain().getCodeSource().getLocation()
        };
        try (URLClassLoader sqlOnly = new URLClassLoader(sources, ClassLoader.getPlatformClassLoader())) {
            for (Class<?> entry : List.of(CheckCatalogRepairRunner.class, JdbcCheckCatalogRepair.class,
                    BackendToBackendCopier.class)) {
                sqlOnly.loadClass(entry.getName()).getDeclaredMethods();
            }
        }
    }

    @Test
    void redisPropagatesLeaseLossInsideScan() {
        Backend backend = mock(Backend.class);
        JedisPool pool = mock(JedisPool.class);
        Jedis jedis = mock(Jedis.class);
        when(backend.id()).thenReturn("redis");
        when(backend.unwrap(JedisPool.class)).thenReturn(Optional.of(pool));
        when(pool.getResource()).thenReturn(jedis);
        AtomicInteger checks = new AtomicInteger();
        IllegalStateException error = assertThrows(IllegalStateException.class, () ->
                CheckCatalogRepairRunner.run(backend, Map.of(7, 8), null, () -> {
                    if (checks.incrementAndGet() == 2) throw new IllegalStateException("lease lost");
                }));
        assertEquals("lease lost", error.getMessage());
        verify(jedis, never()).scan(any(String.class), any(ScanParams.class));
    }

    @Test
    void rejectOverlappingIdsBeforeExecutingAnyWrite() {
        Backend backend = mock(Backend.class);
        assertThrows(IllegalArgumentException.class, () -> CheckCatalogRepairRunner.run(backend, Map.of(1, 2, 2, 3), null));
        assertThrows(IllegalArgumentException.class, () -> CheckCatalogRepairRunner.run(backend, Map.of(1, 2, 2, 1), null));
    }

    @Test
    void redisRepairSkipsPartitionIndexesUpdatesHashAndMovesByCheckIdZset() throws Exception {
        Jedis jedis = mock(Jedis.class);
        JedisPool pool = mock(JedisPool.class);
        when(pool.getResource()).thenReturn(jedis);

        Backend backend = mock(Backend.class);
        when(backend.id()).thenReturn("redis");
        when(backend.unwrap(any())).thenReturn(Optional.empty());
        when(backend.unwrap(JedisPool.class)).thenReturn(Optional.of(pool));

        String checkKey = "grim:grim_checks:7";
        String violKey = "grim:grim_violations:01900000-0000-7000-8000-000000000001";
        String sessionIdx = "grim:grim_violations:by-session_id:sess-1";
        String playerIdx = "grim:grim_violations:by-player_uuid:player-1";
        String checkIdx = "grim:grim_violations:by-check_id:999";
        String timeIdx = "grim:grim_violations:__idx:time";

        when(jedis.scan(eq("0"), any(ScanParams.class)))
                .thenReturn(new ScanResult<>("0", List.of("grim:grim_checks:__idx:by_key", checkKey)))
                .thenReturn(new ScanResult<>("0", List.of(sessionIdx, playerIdx, checkIdx, timeIdx, violKey)))
                .thenReturn(new ScanResult<>("0", List.of("grim:grim_checks:__idx:by_key", checkKey)));

        when(jedis.hgetAll(checkKey)).thenReturn(Map.of(
                "check_id", "7",
                "stable_key", "aim:a",
                "display", "AimA",
                "introduced_version", JdbcCheckCatalogRepair.STUB_VERSION,
                "introduced_at", "1000"));
        when(jedis.hget(violKey, "check_id")).thenReturn("999");
        List<String> keys = List.of(violKey, "grim:grim_violations:by-check_id:7", checkIdx);
        List<String> args = List.of("999", "7", "01900000-0000-7000-8000-000000000001");
        List<String> version = List.of(JdbcCheckCatalogRepair.STUB_VERSION, "3.0.153");
        when(jedis.eval(any(String.class), eq(keys), eq(args))).thenReturn(1L);
        when(jedis.eval(any(String.class), eq(List.of(checkKey)), eq(version))).thenReturn(1L);

        List<CheckCatalogRow> loaded = CheckCatalogRepairRunner.loadCatalogRows(backend);
        assertEquals(1, loaded.size());
        assertEquals(7, loaded.get(0).checkId());

        CheckCatalogRepairResult res = CheckCatalogRepairRunner.run(backend, Map.of(999, 7), "3.0.153");
        assertEquals(1, res.mappingsApplied());
        assertEquals(1L, res.violationsUpdated());
        assertEquals(1L, res.catalogVersionsUpdated());

        verify(jedis, never()).hget(eq(sessionIdx), any());
        verify(jedis, never()).hget(eq(playerIdx), any());
        verify(jedis, never()).hget(eq(checkIdx), any());
        verify(jedis, never()).hget(eq(timeIdx), any());
        verify(jedis).eval(any(String.class), eq(keys), eq(args));
        verify(jedis).eval(any(String.class), eq(List.of(checkKey)), eq(version));
    }
}
